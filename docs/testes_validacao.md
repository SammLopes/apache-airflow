# Relatório de Testes de Validação das Camadas Medalhão (Fato e Dimensões)

Este documento registra detalhadamente os testes de inserção e atualização executados na base de dados de origem (OLTP - SQL Server) e seus respectivos reflexos no Data Warehouse (PostgreSQL) após o processamento automático da pipeline orquestrada no Apache Airflow.

---

## 1. Teste de Validação: Fato Vendas (`gold.fato_vendas`)

### Cenário 1.1: Inserção de Novo Pedido (Fato)
Para validar a inserção incremental de novas transações na Fato, inserimos um novo pedido de teste na base do SQL Server:

```sql
-- Executado no SQL Server
INSERT INTO Sales.SalesOrderHeader (
    RevisionNumber, OrderDate, DueDate, ShipDate, Status, OnlineOrderFlag, 
    PurchaseOrderNumber, AccountNumber, CustomerID, TerritoryID, BillToAddressID, 
    ShipToAddressID, ShipMethodID, SubTotal, TaxAmt, Freight, rowguid, ModifiedDate
) VALUES (
    3, '2026-06-28 22:24:36.580', '2026-07-10', '2026-07-05', 5, 1, 
    'PO12345', '10-4020-0001', 11000, 1, 924, 
    924, 5, 250.00, 20.00, 10.00, NEWID(), '2026-06-28 22:24:36.580'
);

INSERT INTO Sales.SalesOrderDetail (
    SalesOrderID, CarrierTrackingNumber, OrderQty, ProductID, SpecialOfferID, 
    UnitPrice, UnitPriceDiscount, rowguid, ModifiedDate
) VALUES (
    75125, '4911-4020-99', 1, 707, 1, 
    250.00, 0.00, NEWID(), '2026-06-28 22:24:36.580'
);
```

**Validação no PostgreSQL DW:**
A DAG `bronze_sales` capturou o registro de forma incremental usando o watermark de data, e o repassou para as camadas Silver e Gold.
* **Métrica:** O volume de linhas da tabela `gold.fato_vendas` subiu para **59.193** registros.
* **Consulta de Validação:**
  ```sql
  SELECT numero_pedido, preco_unitario, valor_venda FROM gold.fato_vendas WHERE numero_pedido = 'SO75125';
  ```
  *Retorno:* `SO75125 | 250.00 | 250.00`

---

### Cenário 1.2: Atualização de Pedido Existente (Fato)
Para garantir a idempotência e evitar duplicações, simulamos a modificação do preço unitário do mesmo pedido na origem:

```sql
-- Executado no SQL Server
UPDATE Sales.SalesOrderDetail 
SET UnitPrice = 350.00, ModifiedDate = GETDATE() 
WHERE SalesOrderID = 75125;

UPDATE Sales.SalesOrderHeader 
SET SubTotal = 350.00, ModifiedDate = GETDATE() 
WHERE SalesOrderID = 75125;
```

**Validação no PostgreSQL DW:**
A pipeline processou a alteração.
* **Métrica:** A contagem total manteve-se estritamente em **59.193** (provando que não houve duplicação).
* **Consulta de Validação:**
  ```sql
  SELECT numero_pedido, preco_unitario, valor_venda FROM gold.fato_vendas WHERE numero_pedido = 'SO75125';
  ```
  *Retorno:* `SO75125 | 350.00 | 350.00` (Preço atualizado com sucesso).

---

## 2. Teste de Validação: Dimensão Produto (`gold.dim_produto`)

### Cenário 2.1: Inserção de Novo Produto
Inserimos um novo produto na tabela `Production.Product` na origem:

```sql
-- Executado no SQL Server
INSERT INTO Production.Product (
    Name, ProductNumber, MakeFlag, FinishedGoodsFlag, SafetyStockLevel, 
    ReorderPoint, StandardCost, ListPrice, DaysToManufacture, SellStartDate, 
    rowguid, ModifiedDate
) VALUES (
    'Produto Teste Antigravity', 'TEST-0001', 0, 0, 100, 
    75, 10.0, 20.0, 1, GETDATE(), NEWID(), GETDATE()
);
```
*(ID gerado: `1000`)*

**Validação no PostgreSQL DW:**
Após a execução automática da DAG `bronze_product`, a alteração foi propagada até a Gold.
* **Consulta de Validação:**
  ```sql
  SELECT id_produto, nome_produto, preco_lista FROM gold.dim_produto WHERE id_produto = 1000;
  ```
  *Retorno:* `1000 | Produto Teste Antigravity | 20.00`

---

### Cenário 2.2: Atualização do Produto Existente
Alteramos o nome e o preço do produto `1000` no banco OLTP:

```sql
-- Executado no SQL Server
UPDATE Production.Product 
SET Name = 'Produto Teste Antigravity Atualizado', ListPrice = 25.00, ModifiedDate = GETDATE() 
WHERE ProductID = 1000;
```

**Validação no PostgreSQL DW:**
* **Consulta de Validação:**
  ```sql
  SELECT id_produto, nome_produto, preco_lista FROM gold.dim_produto WHERE id_produto = 1000;
  ```
  *Retorno:* `1000 | Produto Teste Antigravity Atualizado | 25.00` (Atualizado corretamente via recarga).

---

## 3. Teste de Validação: Dimensão Cliente (`gold.dim_cliente`)

### Cenário 3.1: Inserção de Novo Cliente
Criamos as entidades de Pessoa, Email e Cliente no SQL Server para registrar um novo cadastro:

```sql
-- Executado no SQL Server
INSERT INTO Person.BusinessEntity (rowguid, ModifiedDate) VALUES (NEWID(), GETDATE());
-- Utilizando o ID retornado (ex: 20778):
INSERT INTO Person.Person (BusinessEntityID, PersonType, NameStyle, FirstName, LastName, EmailPromotion, rowguid, ModifiedDate) 
VALUES (20778, 'IN', 0, 'Cliente Teste', 'Antigravity', 0, NEWID(), GETDATE());

INSERT INTO Person.EmailAddress (BusinessEntityID, EmailAddress, rowguid, ModifiedDate) 
VALUES (20778, 'teste_antigravity@adventureworks.com', NEWID(), GETDATE());

INSERT INTO Sales.Customer (PersonID, TerritoryID, rowguid, ModifiedDate) 
VALUES (20778, 1, NEWID(), GETDATE());
```
*(ID de Cliente gerado: `30119`)*

**Validação no PostgreSQL DW:**
A DAG `bronze_customer` rodou de forma automática e integrou o cliente.
* **Consulta de Validação:**
  ```sql
  SELECT id_cliente, nome_cliente, email FROM gold.dim_cliente WHERE id_cliente = 30119;
  ```
  *Retorno:* `30119 | Cliente Teste Antigravity | teste_antigravity@adventureworks.com`

---

### Cenário 3.2: Atualização do Cliente Existente
Atualizamos o nome do cliente no OLTP:

```sql
-- Executado no SQL Server
UPDATE Person.Person 
SET FirstName = 'Cliente Teste', LastName = 'Antigravity Atualizado', ModifiedDate = GETDATE() 
WHERE BusinessEntityID = 20778;
```

**Validação no PostgreSQL DW:**
* **Consulta de Validação:**
  ```sql
  SELECT id_cliente, nome_cliente, email FROM gold.dim_cliente WHERE id_cliente = 30119;
  ```
  *Retorno:* `30119 | Cliente Teste Antigravity Atualizado | teste_antigravity@adventureworks.com`

---

## Conclusão dos Testes
A arquitetura medalhão local demonstrou completo alinhamento e consistência transacional. As chaves de controle (fatos e dimensões) são sincronizadas com segurança pelas DAGs do Airflow a cada 30 segundos, validando a integridade referencial física e a idempotência do Data Warehouse.
