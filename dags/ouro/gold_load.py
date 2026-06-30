from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

with DAG(
    dag_id='gold_load',
    start_date=datetime(2023, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['gold', 'dw'],
) as dag:

    # Cargas Individuais via SQL com UPSERT (ON CONFLICT DO UPDATE)
    load_cliente = PostgresOperator(
        task_id='load_gold_dim_cliente',
        postgres_conn_id='postgres_dw',
        sql="""
        INSERT INTO gold.dim_cliente (id_cliente, nome_cliente, email, genero, data_nascimento, endereco, cidade, estado, pais, codigo_postal)
        SELECT id_cliente, nome_cliente, email, genero, data_nascimento, endereco, cidade, estado, pais, codigo_postal FROM silver.dim_cliente
        ON CONFLICT (id_cliente) DO UPDATE SET
            nome_cliente = EXCLUDED.nome_cliente,
            email = EXCLUDED.email,
            genero = EXCLUDED.genero,
            data_nascimento = EXCLUDED.data_nascimento,
            endereco = EXCLUDED.endereco,
            cidade = EXCLUDED.cidade,
            estado = EXCLUDED.estado,
            pais = EXCLUDED.pais,
            codigo_postal = EXCLUDED.codigo_postal;
        """
    )

    load_tempo = PostgresOperator(
        task_id='load_gold_dim_tempo',
        postgres_conn_id='postgres_dw',
        sql="""
        INSERT INTO gold.dim_tempo (id_tempo, data, dia, nome_dia, mes, nome_mes, trimestre, ano)
        SELECT id_tempo, data, dia, nome_dia, mes, nome_mes, trimestre, ano FROM silver.dim_tempo
        ON CONFLICT (id_tempo) DO UPDATE SET
            data = EXCLUDED.data,
            dia = EXCLUDED.dia,
            nome_dia = EXCLUDED.nome_dia,
            mes = EXCLUDED.mes,
            nome_mes = EXCLUDED.nome_mes,
            trimestre = EXCLUDED.trimestre,
            ano = EXCLUDED.ano;
        """
    )

    load_territorio = PostgresOperator(
        task_id='load_gold_dim_territorio_vendas',
        postgres_conn_id='postgres_dw',
        sql="""
        INSERT INTO gold.dim_territorio_vendas (id_territorio, regiao_territorio, pais_territorio, grupo_territorio)
        SELECT id_territorio, regiao_territorio, pais_territorio, grupo_territorio FROM silver.dim_territorio_vendas
        ON CONFLICT (id_territorio) DO UPDATE SET
            regiao_territorio = EXCLUDED.regiao_territorio,
            pais_territorio = EXCLUDED.pais_territorio,
            grupo_territorio = EXCLUDED.grupo_territorio;
        """
    )

    load_categoria = PostgresOperator(
        task_id='load_gold_dim_categoria_produto',
        postgres_conn_id='postgres_dw',
        sql="""
        INSERT INTO gold.dim_categoria_produto (id_categoria, nome_categoria)
        SELECT id_categoria, nome_categoria FROM silver.dim_categoria_produto
        ON CONFLICT (id_categoria) DO UPDATE SET
            nome_categoria = EXCLUDED.nome_categoria;
        """
    )

    load_subcategoria = PostgresOperator(
        task_id='load_gold_dim_subcategoria_produto',
        postgres_conn_id='postgres_dw',
        sql="""
        INSERT INTO gold.dim_subcategoria_produto (id_subcategoria, nome_subcategoria, id_categoria)
        SELECT id_subcategoria, nome_subcategoria, id_categoria FROM silver.dim_subcategoria_produto
        ON CONFLICT (id_subcategoria) DO UPDATE SET
            nome_subcategoria = EXCLUDED.nome_subcategoria,
            id_categoria = EXCLUDED.id_categoria;
        """
    )

    load_produto = PostgresOperator(
        task_id='load_gold_dim_produto',
        postgres_conn_id='postgres_dw',
        sql="""
        INSERT INTO gold.dim_produto (id_produto, id_subcategoria, nome_produto, custo_padrao, cor, preco_lista, tamanho)
        SELECT id_produto, id_subcategoria, nome_produto, custo_padrao, cor, preco_lista, tamanho FROM silver.dim_produto
        ON CONFLICT (id_produto) DO UPDATE SET
            id_subcategoria = EXCLUDED.id_subcategoria,
            nome_produto = EXCLUDED.nome_produto,
            custo_padrao = EXCLUDED.custo_padrao,
            cor = EXCLUDED.cor,
            preco_lista = EXCLUDED.preco_lista,
            tamanho = EXCLUDED.tamanho;
        """
    )

    load_fato = PostgresOperator(
        task_id='load_gold_fato_vendas',
        postgres_conn_id='postgres_dw',
        sql="""
        INSERT INTO gold.fato_vendas (id_produto, id_cliente, id_tempo, id_territorio, numero_pedido, linha_pedido, quantidade, preco_unitario, custo_total_produto, valor_venda)
        SELECT id_produto, id_cliente, id_tempo, id_territorio, numero_pedido, linha_pedido, quantidade, preco_unitario, custo_total_produto, valor_venda FROM silver.fato_vendas
        ON CONFLICT (numero_pedido, linha_pedido) DO UPDATE SET
            id_produto = EXCLUDED.id_produto,
            id_cliente = EXCLUDED.id_cliente,
            id_tempo = EXCLUDED.id_tempo,
            id_territorio = EXCLUDED.id_territorio,
            quantidade = EXCLUDED.quantidade,
            preco_unitario = EXCLUDED.preco_unitario,
            custo_total_produto = EXCLUDED.custo_total_produto,
            valor_venda = EXCLUDED.valor_venda;
        """
    )

    # Fluxo de dependências respeitando integridade de PK/FK
    # Como não temos mais a task de truncate global no início, as dimensões independentes podem iniciar imediatamente
    
    # Subcategoria depende de Categoria
    load_categoria >> load_subcategoria
    
    # Produto depende de Subcategoria
    load_subcategoria >> load_produto
    
    # Fato Vendas precisa de todas as dimensões carregadas
    [load_cliente, load_tempo, load_territorio, load_produto] >> load_fato
