from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# Estrutura reutilizável para ingestão de tabelas Full Load
def ingest_table(mssql_query, postgres_table, columns, truncate=True):
    from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    import numpy as np

    mssql_hook = MsSqlHook(mssql_conn_id='mssql_adventureworks')
    postgres_hook = PostgresHook(postgres_conn_id='postgres_dw')
    
    print(f"Iniciando extração do SQL Server para a tabela {postgres_table}...")
    df = mssql_hook.get_pandas_df(mssql_query)
    
    # Tratamento de nulos do pandas para o banco
    df = df.replace({np.nan: None})
    
    # Garantir que todos os valores sejam convertidos para strings de forma segura
    def format_val(val):
        if val is None or val == 'None':
            return None
        if isinstance(val, float):
            if np.isnan(val):
                return None
            if val.is_integer():
                return str(int(val))
            return str(val)
        val_str = str(val).strip()
        if val_str.endswith('.0'):
            try:
                f = float(val_str)
                if f.is_integer():
                    return str(int(f))
            except ValueError:
                pass
        return val_str

    for col in df.columns:
        df[col] = df[col].apply(format_val)
        
    rows = [tuple(x) for x in df.to_numpy()]
    
    if truncate:
        print(f"Limpando a tabela {postgres_table} no PostgreSQL...")
        postgres_hook.run(f"TRUNCATE TABLE {postgres_table};")
        
    if rows:
        print(f"Inserindo {len(rows)} linhas na tabela {postgres_table}...")
        postgres_hook.insert_rows(
            table=postgres_table,
            rows=rows,
            target_fields=columns
        )
    print(f"Ingestão concluída com sucesso para {postgres_table}!")

def ingest_product():
    ingest_table(
        mssql_query="SELECT ProductID, Name, ProductNumber, MakeFlag, FinishedGoodsFlag, Color, SafetyStockLevel, ReorderPoint, StandardCost, ListPrice, Size, SizeUnitMeasureCode, WeightUnitMeasureCode, Weight, DaysToManufacture, ProductLine, Class, Style, ProductSubcategoryID, ProductModelID, SellStartDate, SellEndDate, DiscontinuedDate, rowguid, ModifiedDate FROM Production.Product;",
        postgres_table="bronze.product",
        columns=['product_id', 'name', 'product_number', 'make_flag', 'finished_goods_flag', 'color', 'safety_stock_level', 'reorder_point', 'standard_cost', 'list_price', 'size', 'size_unit_measure_code', 'weight_unit_measure_code', 'weight', 'days_to_manufacture', 'product_line', 'class', 'style', 'product_subcategory_id', 'product_model_id', 'sell_start_date', 'sell_end_date', 'discontinued_date', 'rowguid', 'modified_date']
    )

def ingest_productsubcategory():
    ingest_table(
        mssql_query="SELECT ProductSubcategoryID, ProductCategoryID, Name, rowguid, ModifiedDate FROM Production.ProductSubcategory;",
        postgres_table="bronze.productsubcategory",
        columns=['product_subcategory_id', 'product_category_id', 'name', 'rowguid', 'modified_date']
    )

def ingest_productcategory():
    ingest_table(
        mssql_query="SELECT ProductCategoryID, Name, rowguid, ModifiedDate FROM Production.ProductCategory;",
        postgres_table="bronze.productcategory",
        columns=['product_category_id', 'name', 'rowguid', 'modified_date']
    )

# Definindo a DAG
with DAG(
    dag_id='bronze_product',
    start_date=datetime(2013, 1, 1),
    schedule_interval=timedelta(seconds=30),
    max_active_runs=1,
    catchup=False,
    tags=['bronze', 'product'],
) as dag:

    task_product = PythonOperator(
        task_id='ingest_product',
        python_callable=ingest_product
    )

    task_subcategory = PythonOperator(
        task_id='ingest_productsubcategory',
        python_callable=ingest_productsubcategory
    )

    task_category = PythonOperator(
        task_id='ingest_productcategory',
        python_callable=ingest_productcategory
    )

    # Ingestão em paralelo
    [task_product, task_subcategory, task_category]