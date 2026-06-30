# AdventureWorks Medallion Data Warehouse (ETL Incremental & Airflow)

Este repositório contém a implementação completa de um **Data Warehouse de Vendas** baseado no banco de dados OLTP **AdventureWorks (SQL Server)**, estruturado utilizando a **Arquitetura Medalhão** (Bronze, Silver, Gold), orquestrado no **Apache Airflow** e rodando em ambiente **Docker**.

---

## 🖥️ Estrutura do Repositório

```text
├── dags/
│   ├── bronze/
│   │   ├── bronze_customer.py   # Ingestão de Clientes (Full Load)
│   │   ├── bronze_product.py    # Ingestão de Produtos (Full Load)
│   │   └── bronze_sales.py      # Ingestão de Vendas (Carga Incremental c/ Watermark)
│   ├── prata/
│   │   └── silver_load.py       # Transformações, Cruzamentos e Dimensões Silver
│   └── ouro/
│       └── gold_load.py         # Upserts (ON CONFLICT) para as Tabelas Finais Gold
├── sql/
│   ├── schema_ddl.sql           # Script de Criação física das camadas do DW
│   └── indicadores.sql          # Consulta SQL dos 10 Indicadores de BI requeridos
├── docs/
│   ├── documentacao_artigo.md   # Texto completo explicativo pronto para artigo
│   ├── erros_validacao.md       # Relatório de erros mapeados e correções
│   ├── testes_validacao.md      # Registro passo a passo de inserções/atualizações de teste
│   └── script_teste_dw.sql      # Scripts SQL prontos para colar e rodar testes OLTP vs DW
├── docker-compose.yaml          # Infraestrutura completa em containers
└── tasklist.md                  # Checklist de controle do desenvolvimento do projeto
```

---

## 🚀 Como Executar o Projeto Localmente

### 1. Requisitos Prévios
* **Docker** e **Docker Compose** instalados na máquina host.

### 2. Inicializar a Infraestrutura (Containers)
No diretório raiz do projeto, execute:
```bash
docker-compose up -d
```
Este comando subirá três serviços principais:
1. **sql_server_db:** Origem OLTP contendo a base de dados AdventureWorks.
2. **postgres_dw:** Destino OLAP onde as tabelas Bronze, Silver e Gold são criadas.
3. **Airflow (Scheduler, Webserver, Worker, Triggerer):** Ferramentas de orquestração.

### 3. Criar os Schemas e Tabelas no Data Warehouse
Após os bancos de dados estarem prontos, execute o script DDL no PostgreSQL destino:
```bash
docker exec -i postgres_dw psql -U airflow -d airflow -f /opt/airflow/sql/schema_ddl.sql
```

### 4. Acessar o Apache Airflow
1. Abra o navegador em `http://localhost:8080`.
2. Login padrão: Usuário `airflow` / Senha `airflow`.
3. Você verá 5 DAGs ativas. As DAGs de Bronze (`bronze_sales`, `bronze_product`, `bronze_customer`) estão configuradas com agendamento local automático a cada 30 segundos (via `timedelta`).
4. Ative os botões para deixá-las executando.

---

## 🧪 Validando a Ingestão e Carga Incremental

Para testar as inserções e atualizações em tempo real (provando o funcionamento sem duplicidade):

### Inserir Venda de Teste no OLTP (SQL Server):
Acesse o SQL Server e execute a query da Parte 1 contida em `docs/script_teste_dw.sql`:
```bash
docker exec -i sql_server_db /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "YourStrongPassword123!" -C -d AdventureWorks2025 -Q "SET QUOTED_IDENTIFIER ON; INSERT INTO Sales.SalesOrderHeader (RevisionNumber, OrderDate, DueDate, ShipDate, Status, OnlineOrderFlag, CustomerID, TerritoryID, BillToAddressID, ShipToAddressID, ShipMethodID, SubTotal, TaxAmt, Freight, rowguid, ModifiedDate) VALUES (3, '2026-06-29 21:15:00.000', '2026-07-15', '2026-07-08', 5, 1, 11000, 1, 924, 924, 5, 1500.00, 120.00, 50.00, NEWID(), GETDATE()); DECLARE @SalesOrderID INT = @@IDENTITY; INSERT INTO Sales.SalesOrderDetail (SalesOrderID, CarrierTrackingNumber, OrderQty, ProductID, SpecialOfferID, UnitPrice, UnitPriceDiscount, rowguid, ModifiedDate) VALUES (@SalesOrderID, 'TRK-TESTE-999', 2, 707, 1, 750.00, 0.00, NEWID(), GETDATE());"
```

### Consultar a Venda no DW (PostgreSQL):
Em menos de 1 minuto, a pipeline automática atualizará o DW. Execute no PostgreSQL a consulta analítica dimensional:
```bash
docker exec -i postgres_dw psql -U airflow -d airflow -c "SELECT f.numero_pedido, c.nome_cliente, p.nome_produto, f.quantidade, f.preco_unitario, f.valor_venda, t.data, terr.regiao_territorio FROM gold.fato_vendas f JOIN gold.dim_cliente c ON f.id_cliente = c.id_cliente JOIN gold.dim_produto p ON f.id_produto = p.id_produto JOIN gold.dim_tempo t ON f.id_tempo = t.id_tempo JOIN gold.dim_territorio_vendas terr ON f.id_territorio = terr.id_territorio WHERE f.numero_pedido = 'SO75126';"
```

---

## 📈 Indicadores de Negócio Analíticos
As consultas dos 10 KPIs analíticos finais (como Lucro, Margem, YoY, Ticket Médio e Clientes Ativos) estão salvas no arquivo `sql/indicadores.sql`. Para rodar e extrair o relatório consolidado da camada Gold, execute:
```bash
docker exec -i postgres_dw psql -U airflow -d airflow -f /opt/airflow/sql/indicadores.sql
```
