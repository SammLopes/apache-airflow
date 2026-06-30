-- Consultas SQL para os 10 Indicadores do Data Warehouse
-- Calculados a partir da camada Gold (Refined)

-- 1. Faturamento Total
-- Descrição: Soma do valor de todas as vendas
SELECT 
    SUM(valor_venda) AS faturamento_total 
FROM gold.fato_vendas;

-- 2. Custo Total
-- Descrição: Soma do custo total de todos os produtos vendidos
SELECT 
    SUM(custo_total_produto) AS custo_total 
FROM gold.fato_vendas;

-- 3. Lucro Total
-- Descrição: Faturamento Total menos o Custo Total
SELECT 
    SUM(valor_venda - custo_total_produto) AS lucro_total 
FROM gold.fato_vendas;

-- 4. Margem de Lucro %
-- Descrição: Razão entre o Lucro Total e o Faturamento Total expressa em porcentagem
SELECT 
    (SUM(valor_venda - custo_total_produto) / SUM(valor_venda)) * 100 AS margem_lucro_pct 
FROM gold.fato_vendas;

-- 5. Faturamento Ano Anterior
-- Descrição: Faturamento obtido no ano civil anterior (calculado dinamicamente usando CTE)
WITH faturamento_anual AS (
    SELECT 
        t.ano,
        SUM(f.valor_venda) AS faturamento
    FROM gold.fato_vendas f
    JOIN gold.dim_tempo t ON f.id_tempo = t.id_tempo
    GROUP BY t.ano
)
SELECT 
    atual.ano AS ano,
    anterior.faturamento AS faturamento_ano_anterior
FROM faturamento_anual atual
LEFT JOIN faturamento_anual anterior ON atual.ano = anterior.ano + 1
ORDER BY atual.ano;

-- 6. Crescimento YoY % (Year-over-Year)
-- Descrição: Porcentagem de aumento ou diminuição de faturamento em relação ao ano anterior (via CTE)
WITH faturamento_anual AS (
    SELECT 
        t.ano,
        SUM(f.valor_venda) AS faturamento
    FROM gold.fato_vendas f
    JOIN gold.dim_tempo t ON f.id_tempo = t.id_tempo
    GROUP BY t.ano
)
SELECT 
    atual.ano AS ano,
    atual.faturamento AS faturamento_atual,
    anterior.faturamento AS faturamento_ano_anterior,
    ((atual.faturamento - anterior.faturamento) / anterior.faturamento) * 100 AS crescimento_yoy_pct
FROM faturamento_anual atual
LEFT JOIN faturamento_anual anterior ON atual.ano = anterior.ano + 1
ORDER BY atual.ano;

-- 7. Total de Pedidos
-- Descrição: Contagem distinta dos números de pedidos efetuados
SELECT 
    COUNT(DISTINCT numero_pedido) AS total_pedidos 
FROM gold.fato_vendas;

-- 8. Ticket Médio
-- Descrição: Valor de venda médio por pedido realizado (Faturamento Total dividido por Total de Pedidos)
SELECT 
    SUM(valor_venda) / COUNT(DISTINCT numero_pedido) AS ticket_medio 
FROM gold.fato_vendas;

-- 9. Quantidade de Itens Vendidos
-- Descrição: Soma total das quantidades de itens que foram vendidos
SELECT 
    SUM(quantidade) AS quantidade_itens_vendidos 
FROM gold.fato_vendas;

-- 10. Clientes Ativos
-- Descrição: Contagem distinta de clientes que realizaram pelo menos uma comp-- Consultas SQL para os 10 Indicadores do Data Warehouse
-- Calculados a partir da camada Gold (Refined)

-- 1. Faturamento Total
-- Descrição: Soma do valor de todas as vendas
SELECT 
    SUM(valor_venda) AS faturamento_total 
FROM gold.fato_vendas;

-- 2. Custo Total
-- Descrição: Soma do custo total de todos os produtos vendidos
SELECT 
    SUM(custo_total_produto) AS custo_total 
FROM gold.fato_vendas;

-- 3. Lucro Total
-- Descrição: Faturamento Total menos o Custo Total
SELECT 
    SUM(valor_venda - custo_total_produto) AS lucro_total 
FROM gold.fato_vendas;

-- 4. Margem de Lucro %
-- Descrição: Razão entre o Lucro Total e o Faturamento Total expressa em porcentagem
SELECT 
    (SUM(valor_venda - custo_total_produto) / SUM(valor_venda)) * 100 AS margem_lucro_pct 
FROM gold.fato_vendas;

-- 5. Faturamento Ano Anterior
-- Descrição: Faturamento obtido no ano civil anterior (calculado dinamicamente usando CTE)
WITH faturamento_anual AS (
    SELECT 
        t.ano,
        SUM(f.valor_venda) AS faturamento
    FROM gold.fato_vendas f
    JOIN gold.dim_tempo t ON f.id_tempo = t.id_tempo
    GROUP BY t.ano
)
SELECT 
    atual.ano AS ano,
    anterior.faturamento AS faturamento_ano_anterior
FROM faturamento_anual atual
LEFT JOIN faturamento_anual anterior ON atual.ano = anterior.ano + 1
ORDER BY atual.ano;

-- 6. Crescimento YoY % (Year-over-Year)
-- Descrição: Porcentagem de aumento ou diminuição de faturamento em relação ao ano anterior (via CTE)
WITH faturamento_anual AS (
    SELECT 
        t.ano,
        SUM(f.valor_venda) AS faturamento
    FROM gold.fato_vendas f
    JOIN gold.dim_tempo t ON f.id_tempo = t.id_tempo
    GROUP BY t.ano
)
SELECT 
    atual.ano AS ano,
    atual.faturamento AS faturamento_atual,
    anterior.faturamento AS faturamento_ano_anterior,
    ((atual.faturamento - anterior.faturamento) / anterior.faturamento) * 100 AS crescimento_yoy_pct
FROM faturamento_anual atual
LEFT JOIN faturamento_anual anterior ON atual.ano = anterior.ano + 1
ORDER BY atual.ano;

-- 7. Total de Pedidos
-- Descrição: Contagem distinta dos números de pedidos efetuados
SELECT 
    COUNT(DISTINCT numero_pedido) AS total_pedidos 
FROM gold.fato_vendas;

-- 8. Ticket Médio
-- Descrição: Valor de venda médio por pedido realizado (Faturamento Total dividido por Total de Pedidos)
SELECT 
    SUM(valor_venda) / COUNT(DISTINCT numero_pedido) AS ticket_medio 
FROM gold.fato_vendas;

-- 9. Quantidade de Itens Vendidos
-- Descrição: Soma total das quantidades de itens que foram vendidos
SELECT 
    SUM(quantidade) AS quantidade_itens_vendidos 
FROM gold.fato_vendas;

-- 10. Clientes Ativos
-- Descrição: Contagem distinta de clientes que realizaram pelo menos uma compra
SELECT 
    COUNT(DISTINCT id_cliente) AS clientes_ativos 
FROM gold.fato_vendas;
