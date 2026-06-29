# Mapeamento do Banco de Dados OLTP para o DW (AdventureWorks)

Este documento detalha o mapeamento e as junções necessárias das tabelas transacionais de origem (OLTP no SQL Server `AdventureWorks2025`) para as tabelas dimensionais e fato do Data Warehouse (DW no PostgreSQL, camada Gold).

---

## 1. Tabela Fato: `fato_vendas`

*   **Granularidade:** Linha de item do pedido de venda pela internet.
*   **Filtro de Ingestão:** `Sales.SalesOrderHeader.OnlineOrderFlag = 1` (para selecionar apenas vendas online/internet).

| Campo DW (Gold) | Campo OLTP (Origem SQL Server) | Tipo de Dados OLTP | Regra / Transformação |
| :--- | :--- | :--- | :--- |
| `numero_pedido` | `SOH.SalesOrderNumber` | `NVARCHAR(25)` | Direto |
| `linha_pedido` | `SOD.SalesOrderDetailID` | `INT` | Identificador único da linha do item |
| `id_produto` | `SOD.ProductID` | `INT` | Chave estrangeira |
| `id_cliente` | `SOH.CustomerID` | `INT` | Chave estrangeira |
| `id_tempo` | `SOH.OrderDate` | `DATETIME` | Converter para formato numérico `YYYYMMDD` (ex: `2013-05-17` -> `20130517`) |
| `id_territorio` | `SOH.TerritoryID` | `INT` | Chave estrangeira |
| `quantidade` | `SOD.OrderQty` | `SMALLINT` | Direto |
| `preco_unitario` | `SOD.UnitPrice` | `MONEY` | Direto |
| `custo_total_produto` | `SOD.OrderQty * P.StandardCost` | `MONEY` | Calculado multiplicando a quantidade pelo custo padrão do produto obtido via `Production.Product` |
| `valor_venda` | `SOD.LineTotal` | `NUMERIC(38,6)` | Valor líquido da venda da linha |

### Query SQL de Origem Lógica:
```sql
SELECT 
    SOH.SalesOrderNumber AS numero_pedido,
    SOD.SalesOrderDetailID AS linha_pedido,
    SOD.ProductID AS id_produto,
    SOH.CustomerID AS id_cliente,
    CAST(FORMAT(SOH.OrderDate, 'yyyyMMdd') AS INT) AS id_tempo,
    SOH.TerritoryID AS id_territorio,
    SOD.OrderQty AS quantidade,
    SOD.UnitPrice AS preco_unitario,
    (SOD.OrderQty * P.StandardCost) AS custo_total_produto,
    SOD.LineTotal AS valor_venda
FROM Sales.SalesOrderHeader SOH
JOIN Sales.SalesOrderDetail SOD ON SOH.SalesOrderID = SOD.SalesOrderID
JOIN Production.Product P ON SOD.ProductID = P.ProductID
WHERE SOH.OnlineOrderFlag = 1;
```

---

## 2. Dimensão: `dim_cliente`

Para extrair os dados completos dos clientes incluindo e-mail, dados demográficos e endereço residencial, é necessário relacionar a tabela de cliente com tabelas de pessoas físicas, e-mails, dados de endereço e a view de demografia.

| Campo DW (Gold) | Campo OLTP (Origem SQL Server) | Tipo de Dados OLTP | Regra / Transformação |
| :--- | :--- | :--- | :--- |
| `id_cliente` | `C.CustomerID` | `INT` | Chave primária |
| `nome_cliente` | `P.FirstName + ' ' + P.LastName` | `NVARCHAR(100)` | Concatenação do nome e sobrenome |
| `email` | `E.EmailAddress` | `NVARCHAR(50)` | Obtido da tabela `Person.EmailAddress` |
| `genero` | `D.Gender` | `NVARCHAR(1)` | Obtido da view `Sales.vPersonDemographics` |
| `data_nascimento` | `D.BirthDate` | `DATETIME` | Obtido da view `Sales.vPersonDemographics` |
| `endereco` | `A.AddressLine1` | `NVARCHAR(60)` | Obtido da tabela `Person.Address` via `Person.BusinessEntityAddress` (AddressTypeID = 2 - Home) |
| `cidade` | `A.City` | `NVARCHAR(30)` | Obtido da tabela `Person.Address` |
| `estado` | `SP.Name` | `NVARCHAR(50)` | Obtido da tabela `Person.StateProvince` |
| `pais` | `CR.Name` | `NVARCHAR(50)` | Obtido da tabela `Person.CountryRegion` |
| `codigo_postal` | `A.PostalCode` | `NVARCHAR(15)` | Obtido da tabela `Person.Address` |

### Query SQL de Origem Lógica:
```sql
SELECT 
    C.CustomerID AS id_cliente,
    CONCAT(P.FirstName, ' ', P.LastName) AS nome_cliente,
    E.EmailAddress AS email,
    D.Gender AS genero,
    D.BirthDate AS data_nascimento,
    A.AddressLine1 AS endereco,
    A.City AS cidade,
    SP.Name AS estado,
    CR.Name AS pais,
    A.PostalCode AS codigo_postal
FROM Sales.Customer C
JOIN Person.Person P ON C.PersonID = P.BusinessEntityID
LEFT JOIN Person.EmailAddress E ON P.BusinessEntityID = E.BusinessEntityID
LEFT JOIN Sales.vPersonDemographics D ON P.BusinessEntityID = D.BusinessEntityID
LEFT JOIN Person.BusinessEntityAddress BEA ON P.BusinessEntityID = BEA.BusinessEntityID AND BEA.AddressTypeID = 2 -- 2 = Home
LEFT JOIN Person.Address A ON BEA.AddressID = A.AddressID
LEFT JOIN Person.StateProvince SP ON A.StateProvinceID = SP.StateProvinceID
LEFT JOIN Person.CountryRegion CR ON SP.CountryRegionCode = CR.CountryRegionCode;
```

---

## 3. Dimensão: `dim_produto`

Mapeia as características físicas e precificação dos produtos.

| Campo DW (Gold) | Campo OLTP (Origem SQL Server) | Tipo de Dados OLTP | Regra / Transformação |
| :--- | :--- | :--- | :--- |
| `id_produto` | `ProductID` | `INT` | Chave primária |
| `id_subcategoria` | `ProductSubcategoryID` | `INT` | Chave estrangeira |
| `nome_produto` | `Name` | `NVARCHAR(50)` | Direto |
| `custo_padrao` | `StandardCost` | `MONEY` | Direto |
| `cor` | `Color` | `NVARCHAR(15)` | Direto |
| `preco_lista` | `ListPrice` | `MONEY` | Direto |
| `tamanho` | `Size` | `NVARCHAR(5)` | Direto |

### Query SQL de Origem Lógica:
```sql
SELECT 
    ProductID AS id_produto,
    ProductSubcategoryID AS id_subcategoria,
    Name AS nome_produto,
    StandardCost AS custo_padrao,
    Color AS cor,
    ListPrice AS preco_lista,
    Size AS tamanho
FROM Production.Product;
```

---

## 4. Dimensões de Apoio: Categorias de Produto

Essas tabelas enriquecem a hierarquia de produtos na modelagem.

### Tabela: `dim_subcategoria_produto`
```sql
SELECT 
    ProductSubcategoryID AS id_subcategoria,
    Name AS nome_subcategoria,
    ProductCategoryID AS id_categoria
FROM Production.ProductSubcategory;
```

### Tabela: `dim_categoria_produto`
```sql
SELECT 
    ProductCategoryID AS id_categoria,
    Name AS nome_categoria
FROM Production.ProductCategory;
```

---

## 5. Dimensão: `dim_territorio_vendas`

Armazena as informações das regiões e países de vendas.

| Campo DW (Gold) | Campo OLTP (Origem SQL Server) | Tipo de Dados OLTP | Regra / Transformação |
| :--- | :--- | :--- | :--- |
| `id_territorio` | `TerritoryID` | `INT` | Chave primária |
| `regiao_territorio` | `Name` | `NVARCHAR(50)` | Nome da Região (ex: Southwest, Northwest) |
| `pais_territorio` | `CountryRegionCode` | `NVARCHAR(3)` | Sigla do País (ex: US, CA) |
| `grupo_territorio` | `[Group]` | `NVARCHAR(50)` | Continente/Grupo (ex: North America, Europe) |

### Query SQL de Origem Lógica:
```sql
SELECT 
    TerritoryID AS id_territorio,
    Name AS regiao_territorio,
    CountryRegionCode AS pais_territorio,
    [Group] AS grupo_territorio
FROM Sales.SalesTerritory;
```
