from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

# Definindo a DAG
with DAG(
    dag_id='test_postgres_connection',
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['test'],
) as dag:

    # Tarefa que apenas executa um SELECT para testar a conexão
    test_connection = SQLExecuteQueryOperator(
        task_id='run_select_version',
        conn_id='postgres_dw', # Nome igual ao Conn Id cadastrado no passo 1
        sql="SELECT version();",
    )