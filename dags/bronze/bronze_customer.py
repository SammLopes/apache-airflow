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

# Funções chamadas por cada tarefa
def ingest_customer():
    ingest_table(
        mssql_query="SELECT CustomerID, PersonID, StoreID, TerritoryID, AccountNumber, rowguid, ModifiedDate FROM Sales.Customer;",
        postgres_table="bronze.customer",
        columns=['customer_id', 'person_id', 'store_id', 'territory_id', 'account_number', 'rowguid', 'modified_date']
    )

def ingest_person():
    ingest_table(
        mssql_query="SELECT BusinessEntityID, PersonType, NameStyle, Title, FirstName, MiddleName, LastName, Suffix, EmailPromotion, CAST(AdditionalContactInfo AS NVARCHAR(MAX)) AS AdditionalContactInfo, CAST(Demographics AS NVARCHAR(MAX)) AS Demographics, rowguid, ModifiedDate FROM Person.Person;",
        postgres_table="bronze.person",
        columns=['business_entity_id', 'person_type', 'name_style', 'title', 'first_name', 'middle_name', 'last_name', 'suffix', 'email_promotion', 'additional_contact_info', 'demographics', 'rowguid', 'modified_date']
    )

def ingest_emailaddress():
    ingest_table(
        mssql_query="SELECT BusinessEntityID, EmailAddressID, EmailAddress, rowguid, ModifiedDate FROM Person.EmailAddress;",
        postgres_table="bronze.emailaddress",
        columns=['business_entity_id', 'email_address_id', 'email_address', 'rowguid', 'modified_date']
    )

def ingest_businessentityaddress():
    ingest_table(
        mssql_query="SELECT BusinessEntityID, AddressID, AddressTypeID, rowguid, ModifiedDate FROM Person.BusinessEntityAddress;",
        postgres_table="bronze.businessentityaddress",
        columns=['business_entity_id', 'address_id', 'address_type_id', 'rowguid', 'modified_date']
    )

def ingest_address():
    ingest_table(
        mssql_query="SELECT AddressID, AddressLine1, AddressLine2, City, StateProvinceID, PostalCode, CAST(SpatialLocation AS NVARCHAR(MAX)) AS SpatialLocation, rowguid, ModifiedDate FROM Person.Address;",
        postgres_table="bronze.address",
        columns=['address_id', 'address_line1', 'address_line2', 'city', 'state_province_id', 'postal_code', 'spatial_location', 'rowguid', 'modified_date']
    )

def ingest_stateprovince():
    ingest_table(
        mssql_query="SELECT StateProvinceID, StateProvinceCode, CountryRegionCode, IsOnlyStateProvinceFlag, Name, TerritoryID, rowguid, ModifiedDate FROM Person.StateProvince;",
        postgres_table="bronze.stateprovince",
        columns=['state_province_id', 'state_province_code', 'country_region_code', 'is_only_state_province_flag', 'name', 'territory_id', 'rowguid', 'modified_date']
    )

def ingest_countryregion():
    ingest_table(
        mssql_query="SELECT CountryRegionCode, Name, ModifiedDate FROM Person.CountryRegion;",
        postgres_table="bronze.countryregion",
        columns=['country_region_code', 'name', 'modified_date']
    )

def ingest_vpersondemographics():
    # Nota: SET QUOTED_IDENTIFIER ON é obrigatório para consultar views indexadas e colunas XML
    ingest_table(
        mssql_query="SET QUOTED_IDENTIFIER ON; SELECT BusinessEntityID, BirthDate, Gender FROM Sales.vPersonDemographics WHERE BirthDate IS NOT NULL AND Gender IS NOT NULL;",
        postgres_table="bronze.vpersondemographics",
        columns=['business_entity_id', 'birth_date', 'gender']
    )

# Definindo a DAG
with DAG(
    dag_id='bronze_customer',
    start_date=datetime(2013, 1, 1),
    schedule_interval=timedelta(seconds=30),
    max_active_runs=1,
    catchup=False,
    tags=['bronze', 'customer'],
) as dag:

    task_customer = PythonOperator(
        task_id='ingest_customer',
        python_callable=ingest_customer
    )

    task_person = PythonOperator(
        task_id='ingest_person',
        python_callable=ingest_person
    )

    task_email = PythonOperator(
        task_id='ingest_emailaddress',
        python_callable=ingest_emailaddress
    )

    task_business_address = PythonOperator(
        task_id='ingest_businessentityaddress',
        python_callable=ingest_businessentityaddress
    )

    task_address = PythonOperator(
        task_id='ingest_address',
        python_callable=ingest_address
    )

    task_state = PythonOperator(
        task_id='ingest_stateprovince',
        python_callable=ingest_stateprovince
    )

    task_country = PythonOperator(
        task_id='ingest_countryregion',
        python_callable=ingest_countryregion
    )

    task_demographics = PythonOperator(
        task_id='ingest_vpersondemographics',
        python_callable=ingest_vpersondemographics
    )

    # Definição das dependências (as tabelas de suporte são ingeridas em paralelo)
    [task_customer, task_person, task_email, task_business_address, task_address, task_state, task_country, task_demographics]