from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta

# Estrutura reutilizável para ingestão de tabelas Full Load / Carga Incremental
def ingest_table(mssql_query, postgres_table, columns, truncate=True, pk_column=None):
    from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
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
    elif rows and pk_column:
        # Em carga incremental, deletamos os registros correspondentes para evitar duplicatas (upsert na Bronze)
        pk_index = columns.index(pk_column)
        pk_values = [str(r[pk_index]) for r in rows]
        pk_values_str = ",".join([f"'{x}'" for x in pk_values])
        print(f"Deletando {len(pk_values)} registros existentes na tabela {postgres_table} para atualização...")
        postgres_hook.run(f"DELETE FROM {postgres_table} WHERE {pk_column} IN ({pk_values_str});")
        
    if rows:
        print(f"Inserindo {len(rows)} linhas na tabela {postgres_table}...")
        postgres_hook.insert_rows(
            table=postgres_table,
            rows=rows,
            target_fields=columns
        )
    print(f"Ingestão concluída com sucesso para {postgres_table}!")

def ingest_salesorderheader():
    postgres_hook = PostgresHook(postgres_conn_id='postgres_dw')
    max_date_res = postgres_hook.get_first("SELECT MAX(modified_date) FROM bronze.salesorderheader;")
    max_date = max_date_res[0] if max_date_res and max_date_res[0] is not None else None
    
    if max_date:
        if isinstance(max_date, str):
            import pandas as pd
            max_date = pd.to_datetime(max_date)
        max_date_str = max_date.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            
        print(f"Maior data de modificação encontrada na Bronze (Header): {max_date_str}. Executando carga incremental...")
        query = f"""
        SELECT 
            SalesOrderID, RevisionNumber, OrderDate, DueDate, ShipDate, 
            Status, OnlineOrderFlag, SalesOrderNumber, PurchaseOrderNumber, 
            AccountNumber, CustomerID, SalesPersonID, TerritoryID, 
            BillToAddressID, ShipToAddressID, ShipMethodID, CreditCardID, 
            CreditCardApprovalCode, CurrencyRateID, SubTotal, TaxAmt, 
            Freight, TotalDue, Comment, rowguid, ModifiedDate 
        FROM Sales.SalesOrderHeader 
        WHERE OnlineOrderFlag = 1 
          AND ModifiedDate > '{max_date_str}';
        """
        truncate = False
    else:
        print("Nenhum dado encontrado na Bronze (Header). Executando carga total (Full Load) de 2023...")
        query = """
        SELECT 
            SalesOrderID, RevisionNumber, OrderDate, DueDate, ShipDate, 
            Status, OnlineOrderFlag, SalesOrderNumber, PurchaseOrderNumber, 
            AccountNumber, CustomerID, SalesPersonID, TerritoryID, 
            BillToAddressID, ShipToAddressID, ShipMethodID, CreditCardID, 
            CreditCardApprovalCode, CurrencyRateID, SubTotal, TaxAmt, 
            Freight, TotalDue, Comment, rowguid, ModifiedDate 
        FROM Sales.SalesOrderHeader 
        WHERE OnlineOrderFlag = 1;
        """
        truncate = True

    ingest_table(
        mssql_query=query,
        postgres_table="bronze.salesorderheader",
        columns=[
            'sales_order_id', 'revision_number', 'order_date', 'due_date', 'ship_date', 
            'status', 'online_order_flag', 'sales_order_number', 'purchase_order_number', 
            'account_number', 'customer_id', 'sales_person_id', 'territory_id', 
            'bill_to_address_id', 'ship_to_address_id', 'ship_method_id', 'credit_card_id', 
            'credit_card_approval_code', 'currency_rate_id', 'sub_total', 'tax_amt', 
            'freight', 'total_due', 'comment', 'rowguid', 'modified_date'
        ],
        truncate=truncate,
        pk_column='sales_order_id'
    )

def ingest_salesorderdetail():
    postgres_hook = PostgresHook(postgres_conn_id='postgres_dw')
    max_date_res = postgres_hook.get_first("SELECT MAX(modified_date) FROM bronze.salesorderdetail;")
    max_date = max_date_res[0] if max_date_res and max_date_res[0] is not None else None
    
    if max_date:
        if isinstance(max_date, str):
            import pandas as pd
            max_date = pd.to_datetime(max_date)
        max_date_str = max_date.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            
        print(f"Maior data de modificação encontrada na Bronze (Detail): {max_date_str}. Executando carga incremental...")
        query = f"""
        SELECT 
            SOD.SalesOrderID, SOD.SalesOrderDetailID, SOD.CarrierTrackingNumber, 
            SOD.OrderQty, SOD.ProductID, SOD.SpecialOfferID, SOD.UnitPrice, 
            SOD.UnitPriceDiscount, SOD.LineTotal, SOD.rowguid, SOD.ModifiedDate 
        FROM Sales.SalesOrderDetail SOD 
        WHERE SOD.ModifiedDate > '{max_date_str}';
        """
        truncate = False
    else:
        print("Nenhum dado encontrado na Bronze (Detail). Executando carga total (Full Load) de 2023...")
        query = """
        SELECT 
            SOD.SalesOrderID, SOD.SalesOrderDetailID, SOD.CarrierTrackingNumber, 
            SOD.OrderQty, SOD.ProductID, SOD.SpecialOfferID, SOD.UnitPrice, 
            SOD.UnitPriceDiscount, SOD.LineTotal, SOD.rowguid, SOD.ModifiedDate 
        FROM Sales.SalesOrderDetail SOD 
        JOIN Sales.SalesOrderHeader SOH ON SOD.SalesOrderID = SOH.SalesOrderID 
        WHERE SOH.OnlineOrderFlag = 1;
        """
        truncate = True

    ingest_table(
        mssql_query=query,
        postgres_table="bronze.salesorderdetail",
        columns=[
            'sales_order_id', 'sales_order_detail_id', 'carrier_tracking_number', 
            'order_qty', 'product_id', 'special_offer_id', 'unit_price', 
            'unit_price_discount', 'line_total', 'rowguid', 'modified_date'
        ],
        truncate=truncate,
        pk_column='sales_order_detail_id'
    )

def ingest_salesterritory():
    ingest_table(
        mssql_query="SELECT TerritoryID, Name, CountryRegionCode, [Group], SalesYTD, SalesLastYear, CostYTD, CostLastYear, rowguid, ModifiedDate FROM Sales.SalesTerritory;",
        postgres_table="bronze.salesterritory",
        columns=['territory_id', 'name', 'country_region_code', '"group"', 'sales_ytd', 'sales_last_year', 'cost_ytd', 'cost_last_year', 'rowguid', 'modified_date'],
        truncate=True # Sempre carga total pois a tabela é muito pequena (10 registros)
    )

# Definindo a DAG
with DAG(
    dag_id='bronze_sales',
    start_date=datetime(2023, 1, 1),
    schedule_interval=timedelta(seconds=30),
    max_active_runs=1,
    catchup=False,
    tags=['bronze', 'sales'],
) as dag:

    task_header = PythonOperator(
        task_id='ingest_salesorderheader',
        python_callable=ingest_salesorderheader
    )

    task_detail = PythonOperator(
        task_id='ingest_salesorderdetail',
        python_callable=ingest_salesorderdetail
    )

    task_territory = PythonOperator(
        task_id='ingest_salesterritory',
        python_callable=ingest_salesterritory
    )

    # Gatilho automático para a camada Silver
    trigger_silver = TriggerDagRunOperator(
        task_id='trigger_silver_load',
        trigger_dag_id='silver_load',
        wait_for_completion=False
    )

    # Fluxo de execução
    [task_header, task_detail, task_territory] >> trigger_silver