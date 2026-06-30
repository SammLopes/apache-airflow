from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime

# Funções auxiliares de leitura e gravação
def get_df_from_postgres(sql):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    import numpy as np
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_dw')
    df = postgres_hook.get_pandas_df(sql)
    df = df.replace({np.nan: None})
    return df

def save_df_to_postgres(df, table_name):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_dw')
    engine = postgres_hook.get_sqlalchemy_engine()
    
    schema, table = table_name.split('.')
    
    print(f"Truncando a tabela {table_name}...")
    postgres_hook.run(f"TRUNCATE TABLE {table_name};")
    
    print(f"Escrevendo {len(df)} linhas na tabela {table_name}...")
    df.to_sql(table, con=engine, schema=schema, if_exists='append', index=False)
    print(f"Carga da tabela {table_name} concluída com sucesso!")

# Tarefas de Carga das Dimensões e Fato
def load_dim_tempo():
    import pandas as pd
    import numpy as np
    
    print("Iniciando a carga de dim_tempo a partir do CSV...")
    df = pd.read_csv('/opt/airflow/dags/prata/dim_tempo.csv')
    
    dia_map = {
        'Monday': 'Segunda-feira', 'Tuesday': 'Terça-feira', 'Wednesday': 'Quarta-feira',
        'Thursday': 'Quinta-feira', 'Friday': 'Sexta-feira', 'Saturday': 'Sábado', 'Sunday': 'Domingo'
    }
    mes_map = {
        'January': 'Janeiro', 'February': 'Fevereiro', 'March': 'Março', 'April': 'Abril',
        'May': 'Maio', 'June': 'Junho', 'July': 'Julho', 'August': 'Agosto',
        'September': 'Setembro', 'October': 'Outubro', 'November': 'Novembro', 'December': 'Dezembro'
    }
    df['nome_dia'] = df['nome_dia'].map(dia_map)
    df['nome_mes'] = df['nome_mes'].map(mes_map)
    
    df['id_tempo'] = df['id_tempo'].astype(int)
    df['data'] = pd.to_datetime(df['data'], errors='coerce', format='mixed').dt.date
    df['dia'] = df['dia'].astype(int)
    df['mes'] = df['mes'].astype(int)
    df['trimestre'] = df['trimestre'].astype(int)
    df['ano'] = df['ano'].astype(int)

    # Gerar datas adicionais para os anos de 2020 a 2030 dinamicamente
    print("Gerando datas adicionais para os anos de 2020 a 2030...")
    dates_ext = pd.date_range(start='2020-01-01', end='2030-12-31')
    df_ext = pd.DataFrame()
    df_ext['data'] = dates_ext.date
    df_ext['id_tempo'] = dates_ext.strftime('%Y%m%d').astype(int)
    df_ext['dia'] = dates_ext.day
    
    dia_map_pt = {
        0: 'Segunda-feira', 1: 'Terça-feira', 2: 'Quarta-feira',
        3: 'Quinta-feira', 4: 'Sexta-feira', 5: 'Sábado', 6: 'Domingo'
    }
    df_ext['nome_dia'] = dates_ext.weekday.map(dia_map_pt)
    df_ext['mes'] = dates_ext.month
    
    mes_map_pt = {
        1: 'Janeiro', 2: 'Fevereiro', 3: 'Março', 4: 'Abril',
        5: 'Maio', 6: 'Junho', 7: 'Julho', 8: 'Agosto',
        9: 'Setembro', 10: 'Outubro', 11: 'Novembro', 12: 'Dezembro'
    }
    df_ext['nome_mes'] = dates_ext.month.map(mes_map_pt)
    df_ext['trimestre'] = dates_ext.quarter
    df_ext['ano'] = dates_ext.year
    
    df_ext = df_ext[['id_tempo', 'data', 'dia', 'nome_dia', 'mes', 'nome_mes', 'trimestre', 'ano']]
    
    # Concatenar CSV com os anos estendidos
    df_final = pd.concat([df, df_ext], ignore_index=True)
    df_final = df_final.replace({np.nan: None})
    
    save_df_to_postgres(df_final, 'silver.dim_tempo')

def load_dim_cliente():
    import pandas as pd
    import numpy as np
    
    print("Buscando dados da camada Bronze para a dim_cliente...")
    df_cust = get_df_from_postgres("SELECT customer_id, person_id FROM bronze.customer;")
    df_pers = get_df_from_postgres("SELECT business_entity_id, first_name, middle_name, last_name FROM bronze.person;")
    df_email = get_df_from_postgres("SELECT business_entity_id, email_address FROM bronze.emailaddress;")
    df_demo = get_df_from_postgres("SELECT business_entity_id, birth_date, gender FROM bronze.vpersondemographics;")
    df_bea = get_df_from_postgres("SELECT business_entity_id, address_id, address_type_id FROM bronze.businessentityaddress;")
    df_addr = get_df_from_postgres("SELECT address_id, address_line1, city, state_province_id, postal_code FROM bronze.address;")
    df_state = get_df_from_postgres("SELECT state_province_id, name, country_region_code FROM bronze.stateprovince;")
    df_country = get_df_from_postgres("SELECT country_region_code, name FROM bronze.countryregion;")
    
    print("Executando transformações e junções em Pandas...")
    # Filtro de endereço residencial (AddressTypeID = 2)
    df_bea_home = df_bea[df_bea['address_type_id'] == '2']
    
    # Joins
    df = df_cust.merge(df_pers, left_on='person_id', right_on='business_entity_id', how='inner')
    df = df.merge(df_email, on='business_entity_id', how='inner')
    df = df.merge(df_demo, on='business_entity_id', how='left')
    df = df.merge(df_bea_home, on='business_entity_id', how='left')
    df = df.merge(df_addr, on='address_id', how='left')
    df = df.merge(df_state, on='state_province_id', how='left', suffixes=('', '_state'))
    df = df.merge(df_country, on='country_region_code', how='left', suffixes=('', '_country'))
    
    # Nome do cliente tratado
    middle = df['middle_name'].fillna('').str.strip()
    middle_spaced = np.where(middle != '', middle + ' ', '')
    df['nome_cliente'] = df['first_name'].str.strip() + ' ' + middle_spaced + df['last_name'].str.strip()
    df['nome_cliente'] = df['nome_cliente'].str.replace(r'\s+', ' ', regex=True).str.strip()
    
    # Seleção de colunas finais
    df_final = pd.DataFrame()
    df_final['id_cliente'] = df['customer_id'].astype(int)
    df_final['nome_cliente'] = df['nome_cliente']
    df_final['email'] = df['email_address']
    # Tratando gênero com função robusta
    df_final['genero'] = df['gender'].apply(lambda x: str(x)[0].upper() if pd.notnull(x) and str(x) != 'None' and str(x) != '' else None)
    df_final['data_nascimento'] = pd.to_datetime(df['birth_date'], errors='coerce', format='mixed').dt.date
    df_final['endereco'] = df['address_line1']
    df_final['cidade'] = df['city']
    df_final['estado'] = df['name']
    df_final['pais'] = df['name_country']
    df_final['codigo_postal'] = df['postal_code']
    
    df_final = df_final.replace({np.nan: None})
    
    save_df_to_postgres(df_final, 'silver.dim_cliente')

def load_dim_categoria_produto():
    import pandas as pd
    
    df_cat = get_df_from_postgres("SELECT product_category_id, name FROM bronze.productcategory;")
    df_final = pd.DataFrame()
    df_final['id_categoria'] = df_cat['product_category_id'].astype(int)
    df_final['nome_categoria'] = df_cat['name']
    
    save_df_to_postgres(df_final, 'silver.dim_categoria_produto')

def load_dim_subcategoria_produto():
    import pandas as pd
    
    df_sub = get_df_from_postgres("SELECT product_subcategory_id, name, product_category_id FROM bronze.productsubcategory;")
    df_final = pd.DataFrame()
    df_final['id_subcategoria'] = df_sub['product_subcategory_id'].astype(int)
    df_final['nome_subcategoria'] = df_sub['name']
    df_final['id_categoria'] = df_sub['product_category_id'].astype(int)
    
    save_df_to_postgres(df_final, 'silver.dim_subcategoria_produto')

def load_dim_produto():
    import pandas as pd
    import numpy as np
    
    df_prod = get_df_from_postgres("SELECT product_id, product_subcategory_id, name, standard_cost, color, list_price, size FROM bronze.product;")
    
    df_final = pd.DataFrame()
    df_final['id_produto'] = df_prod['product_id'].astype(int)
    df_final['id_subcategoria'] = pd.to_numeric(df_prod['product_subcategory_id'], errors='coerce').astype('Int64')
    df_final['nome_produto'] = df_prod['name']
    df_final['custo_padrao'] = pd.to_numeric(df_prod['standard_cost'], errors='coerce').fillna(0.0).astype(float)
    df_final['cor'] = df_prod['color'].fillna('Não Aplicável')
    df_final['preco_lista'] = pd.to_numeric(df_prod['list_price'], errors='coerce').fillna(0.0).astype(float)
    df_final['tamanho'] = df_prod['size'].fillna('Não Aplicável')
    
    df_final = df_final.replace({np.nan: None})
    
    save_df_to_postgres(df_final, 'silver.dim_produto')

def load_dim_territorio_vendas():
    import pandas as pd
    
    df_terr = get_df_from_postgres('SELECT territory_id, name, country_region_code, "group" FROM bronze.salesterritory;')
    df_final = pd.DataFrame()
    df_final['id_territorio'] = df_terr['territory_id'].astype(int)
    df_final['regiao_territorio'] = df_terr['name']
    df_final['pais_territorio'] = df_terr['country_region_code']
    df_final['grupo_territorio'] = df_terr['group']
    
    save_df_to_postgres(df_final, 'silver.dim_territorio_vendas')

def load_fato_vendas():
    import pandas as pd
    import numpy as np
    
    print("Carregando tabelas para a fato_vendas...")
    df_soh = get_df_from_postgres("SELECT sales_order_id, customer_id, order_date, territory_id, sales_order_number FROM bronze.salesorderheader;")
    df_sod = get_df_from_postgres("SELECT sales_order_id, sales_order_detail_id, product_id, order_qty, unit_price, line_total FROM bronze.salesorderdetail;")
    df_p = get_df_from_postgres("SELECT product_id, standard_cost FROM bronze.product;")
    
    print("Executando transformações da fato em Pandas...")
    df = df_sod.merge(df_soh, on='sales_order_id', how='inner')
    df = df.merge(df_p, on='product_id', how='inner')
    
    df_final = pd.DataFrame()
    df_final['id_produto'] = df['product_id'].astype(int)
    df_final['id_cliente'] = df['customer_id'].astype(int)
    df_final['id_tempo'] = pd.to_datetime(df['order_date'], format='mixed').dt.strftime('%Y%m%d').astype(int)
    df_final['id_territorio'] = df['territory_id'].astype(int)
    df_final['numero_pedido'] = df['sales_order_number']
    df_final['linha_pedido'] = df['sales_order_detail_id'].astype(int)
    df_final['quantidade'] = df['order_qty'].astype(int)
    df_final['preco_unitario'] = pd.to_numeric(df['unit_price'], errors='coerce').fillna(0.0).astype(float)
    
    # custo_total_produto = quantidade * custo_padrao
    custo_padrao = pd.to_numeric(df['standard_cost'], errors='coerce').fillna(0.0).astype(float)
    df_final['custo_total_produto'] = df_final['quantidade'] * custo_padrao
    
    df_final['valor_venda'] = pd.to_numeric(df['line_total'], errors='coerce').fillna(0.0).astype(float)
    
    df_final = df_final.replace({np.nan: None})
    
    save_df_to_postgres(df_final, 'silver.fato_vendas')

# Definição da DAG
with DAG(
    dag_id='silver_load',
    start_date=datetime(2013, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['silver', 'dw'],
) as dag:

    task_tempo = PythonOperator(
        task_id='load_dim_tempo',
        python_callable=load_dim_tempo
    )

    task_cliente = PythonOperator(
        task_id='load_dim_cliente',
        python_callable=load_dim_cliente
    )

    task_categoria = PythonOperator(
        task_id='load_dim_categoria_produto',
        python_callable=load_dim_categoria_produto
    )

    task_subcategoria = PythonOperator(
        task_id='load_dim_subcategoria_produto',
        python_callable=load_dim_subcategoria_produto
    )

    task_produto = PythonOperator(
        task_id='load_dim_produto',
        python_callable=load_dim_produto
    )

    task_territorio = PythonOperator(
        task_id='load_dim_territorio_vendas',
        python_callable=load_dim_territorio_vendas
    )

    task_fato = PythonOperator(
        task_id='load_fato_vendas',
        python_callable=load_fato_vendas
    )

    # Ordem das dependências para manter integridade
    task_categoria >> task_subcategoria >> task_produto
    
    # A Fato Vendas precisa de todas as dimensões carregadas
    [task_tempo, task_cliente, task_territorio, task_produto] >> task_fato

    # Gatilho automático para a camada Gold
    trigger_gold = TriggerDagRunOperator(
        task_id='trigger_gold_load',
        trigger_dag_id='gold_load',
        wait_for_completion=False
    )

    task_fato >> trigger_gold
