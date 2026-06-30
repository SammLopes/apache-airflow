-- ============================================================================
-- PARTE 1: INSERÇÃO DE DADOS NO OLTP (SQL Server)
-- Execute este script no banco de origem AdventureWorks para simular uma nova venda
-- ============================================================================

-- 1. Inserir o Cabeçalho da Venda (SalesOrderHeader)
INSERT INTO Sales.SalesOrderHeader (
    RevisionNumber, 
    OrderDate, 
    DueDate, 
    ShipDate, 
    Status, 
    OnlineOrderFlag, 
    PurchaseOrderNumber, 
    AccountNumber, 
    CustomerID, 
    TerritoryID, 
    BillToAddressID, 
    ShipToAddressID, 
    ShipMethodID, 
    SubTotal, 
    TaxAmt, 
    Freight, 
    rowguid, 
    ModifiedDate
) VALUES (
    3, 
    '2026-06-29 21:15:00.000', -- Data do Pedido
    '2026-07-15 00:00:00.000', 
    '2026-07-08 00:00:00.000', 
    5, -- Status: Shipped
    1, -- Online Order Flag (Apenas pedidos online são ingeridos)
    'PO-TESTE-999', 
    'AW00011000', 
    11000, -- ID do Cliente existente
    1, -- ID do Território
    924, -- ID do Endereço de Cobrança
    924, -- ID do Endereço de Envio
    5, -- ID do Método de Envio
    1500.00, -- Subtotal
    120.00, -- TaxAmt
    50.00, -- Freight
    NEWID(), 
    GETDATE() -- ModifiedDate (Garante a detecção pela carga incremental)
);

-- Obter o ID gerado para o Cabeçalho (@@IDENTITY do SQL Server será 75126 em ambiente limpo)
DECLARE @SalesOrderID INT = @@IDENTITY;

-- 2. Inserir os Detalhes da Venda (SalesOrderDetail)
INSERT INTO Sales.SalesOrderDetail (
    SalesOrderID, 
    CarrierTrackingNumber, 
    OrderQty, 
    ProductID, 
    SpecialOfferID, 
    UnitPrice, 
    UnitPriceDiscount, 
    rowguid, 
    ModifiedDate
) VALUES (
    @SalesOrderID, 
    'TRK-TESTE-999', 
    2, -- Quantidade de itens
    707, -- ID do Produto (Sport-100 Helmet, Red)
    1, -- Sem desconto especial
    750.00, -- Preço Unitário
    0.00, -- Desconto
    NEWID(), 
    GETDATE() -- ModifiedDate (Garante a detecção pela carga incremental)
);


-- ============================================================================
-- PARTE 2: CONSULTA NO MODELO MULTIDIMENSIONAL (PostgreSQL DW)
-- Execute este script no PostgreSQL para validar a junção dimensional e ver a venda
-- ============================================================================

SELECT 
    f.numero_pedido,
    f.linha_pedido,
    c.nome_cliente,
    c.email AS email_cliente,
    p.nome_produto,
    p.preco_lista AS preco_tabela_produto,
    f.quantidade,
    f.preco_unitario AS preco_pago_unitario,
    f.custo_total_produto,
    f.valor_venda,
    t.data AS data_pedido,
    t.nome_dia AS dia_semana,
    terr.regiao_territorio AS territorio_vendas
FROM gold.fato_vendas f
JOIN gold.dim_cliente c ON f.id_cliente = c.id_cliente
JOIN gold.dim_produto p ON f.id_produto = p.id_produto
JOIN gold.dim_tempo t ON f.id_tempo = t.id_tempo
JOIN gold.dim_territorio_vendas terr ON f.id_territorio = terr.id_territorio
WHERE f.numero_pedido = (
    -- Busca dinamicamente o número do último pedido inserido de teste
    SELECT MAX(numero_pedido) FROM gold.fato_vendas WHERE numero_pedido LIKE 'SO%'
);
