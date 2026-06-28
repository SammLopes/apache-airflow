from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from datetime import datetime

def list_mssql_objects():
    # Conecta usando o ID definido no Airflow
    hook = MsSqlHook(mssql_conn_id='mssql_adventureworks')
    
    # Query para listar bancos e tabelas
    sql = """
    SELECT TABLE_CATALOG AS Banco, TABLE_SCHEMA, TABLE_NAME 
    FROM INFORMATION_SCHEMA.TABLES;
    """
    
    df = hook.get_pandas_df(sql)
    print("--- Tabelas encontradas no SQL Server ---")
    print(df)

with DAG(
    dag_id='test_mssql_connection',
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:

    list_tables = PythonOperator(
        task_id='list_tables_task',
        python_callable=list_mssql_objects
    )