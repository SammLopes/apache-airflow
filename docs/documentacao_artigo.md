# Implementação de um Data Warehouse de Vendas com Arquitetura Medalhão: ETL Incremental, Modelagem Dimensional e Orquestração com Apache Airflow

---

## 1. Introdução e Contextualização
Este trabalho apresenta a modelagem e a implementação prática de um Data Warehouse (DW) para a área de vendas da empresa fictícia **AdventureWorks** (base de dados OLTP hospedada no SQL Server). O objetivo principal é extrair dados operacionais estruturados de vendas, clientes, territórios e produtos, transformando-os em informações prontas para análise de negócios e tomada de decisões estratégicas. 

Para atingir a eficiência de processamento necessária em ambientes de produção de larga escala, foi projetada uma arquitetura que utiliza **Cargas Incrementais** nas tabelas transacionais de vendas e atualizações automatizadas nas tabelas de dimensões, reduzindo significativamente o tráfego de rede e o consumo de recursos computacionais.

---

## 2. Arquitetura da Solução (Modelo Medalhão)
A pipeline de processamento foi estruturada em três camadas físicas (schemas) no banco de dados PostgreSQL DW:

```
[ SQL Server OLTP ]
         │
         ▼  (Extração Periódica via Airflow)
┌──────────────────────────────────────────────┐
│ Schema BRONZE (Dados brutos / Raw Data)      │
└──────────────────────────────────────────────┘
         │
         ▼  (Limpeza, Padronização e Enriquecimento)
┌──────────────────────────────────────────────┐
│ Schema SILVER (Tabelas Trusted limpas)       │
└──────────────────────────────────────────────┘
         │
         ▼  (Modelagem Multidimensional / Star Schema)
┌──────────────────────────────────────────────┐
│ Schema GOLD (Fato e Dimensões prontas)       │
└──────────────────────────────────────────────┘
```

1. **Camada Bronze (Raw):** Dados extraídos diretamente da origem sem modificação estrutural. Tabelas de clientes, produtos e territórios passam por carga total (Full Load), enquanto as tabelas de vendas operam em carga incremental baseada em data de modificação (`ModifiedDate`).
2. **Camada Silver (Trusted):** Limpeza de dados nulos, remoção de colunas desnecessárias para análise, padronização de formatação de datas e criação da dimensão de tempo com geração dinâmica.
3. **Camada Gold (Refined):** Tabelas finais estruturadas no modelo estrela (Star Schema), utilizando chaves primárias e integridade referencial por chaves estrangeiras (`FK`), otimizadas para consultas analíticas de alta performance.

---

## 3. Modelagem Dimensional (Star Schema)
O modelo foi projetado na modelagem multidimensional **Star Schema** para otimizar o tempo de resposta das consultas de BI.

### 3.1. Granularidade
A granularidade definida para a tabela fato é a **linha de item de pedido de venda** (`SalesOrderDetail`). Isso permite que os gestores analisem as vendas em seu nível mais detalhado (produto a produto dentro de cada nota de venda).

### 3.2. Estrutura das Tabelas do Data Warehouse

#### Tabela Fato: `gold.fato_vendas`
* `numero_pedido` (VARCHAR): Chave física natural do pedido de venda.
* `linha_pedido` (INT): Identificador único da linha do item.
* `id_produto` (INT - FK): Aponta para `gold.dim_produto`.
* `id_cliente` (INT - FK): Aponta para `gold.dim_cliente`.
* `id_tempo` (INT - FK): Código inteligente da data (AAAAMMDD), aponta para `gold.dim_tempo`.
* `id_territorio` (INT - FK): Aponta para `gold.dim_territorio_vendas`.
* `quantidade` (INT): Quantidade de itens vendidos.
* `preco_unitario` (NUMERIC): Preço unitário faturado do item.
* `custo_total_produto` (NUMERIC): Custo padrão do produto acumulado na quantidade.
* `valor_venda` (NUMERIC): Faturamento bruto da linha (Quantidade * Preço Unitário).

#### Dimensão Cliente: `gold.dim_cliente`
* `id_cliente` (INT - PK): Código do cliente no sistema.
* `nome_cliente` (VARCHAR): Nome completo do cliente tratado e concatenado.
* `email` (VARCHAR): Endereço de correio eletrônico.
* `genero` (VARCHAR): Sexo do cliente (M/F).
* `data_nascimento` (DATE): Data de nascimento do cliente.
* `endereco` (VARCHAR), `cidade` (VARCHAR), `estado` (VARCHAR), `pais` (VARCHAR), `codigo_postal` (VARCHAR): Dados demográficos e geográficos do cliente.

#### Dimensão Produto: `gold.dim_produto`
* `id_produto` (INT - PK): Código de cadastro do produto.
* `nome_produto` (VARCHAR): Nome comercial.
* `custo_padrao` (NUMERIC): Custo padrão de fabricação.
* `preco_lista` (NUMERIC): Preço sugerido de tabela.
* `cor` (VARCHAR), `tamanho` (VARCHAR): Atributos do produto.
* `id_subcategoria` (INT), `nome_subcategoria` (VARCHAR), `id_categoria` (INT), `nome_categoria` (VARCHAR): Detalhamento hierárquico do produto para agregações.

#### Dimensão Tempo: `gold.dim_tempo`
* `id_tempo` (INT - PK): Formato chave numérica `AAAAMMDD`.
* `data` (DATE): Data real por extenso.
* `dia` (INT), `nome_dia` (VARCHAR), `mes` (INT), `nome_mes` (VARCHAR), `trimestre` (INT), `ano` (INT).

---

## 4. Estratégia de ETL Incremental e Resolução de Erros

### 4.1. Ingestão Incremental baseada em Watermark (Camada Bronze)
Para as tabelas `salesorderheader` e `salesorderdetail`, a extração busca o maior valor de modificação persistido no PostgreSQL destino:
```sql
SELECT MAX(modified_date) FROM bronze.salesorderheader;
```
Se a tabela contiver dados, a DAG do Airflow executa uma consulta parametrizada contra o SQL Server OLTP solicitando apenas registros criados ou alterados após o watermark:
```sql
SELECT ... FROM Sales.SalesOrderHeader WHERE ModifiedDate > '{max_date}';
```
Para garantir a integridade e evitar duplicações na camada Bronze, as linhas de pedidos correspondentes aos novos registros do lote incremental são previamente removidas da Bronze (`DELETE WHERE sales_order_id IN (...)`) antes da inserção das versões atualizadas.

### 4.2. Resolução de Desafios Técnicos durante a Ingestão
Durante a fase de validação da pipeline de produção no ambiente local, deparamo-nos com e resolvemos três problemas cruciais:

1. **Incompatibilidade de Casas Decimais (Watermark):** O PostgreSQL retorna o timestamp com até 6 dígitos de fração de segundos (microssegundos), que é rejeitado pelo driver do SQL Server `DATETIME` (suporta apenas 3 dígitos - milissegundos). A string de watermark foi tratada via Python fatiando o timestamp (`[:-3]`).
2. **Erro de Integridade Referencial (Chave Estrangeira):** A ingestão de vendas históricas trouxe registros a partir de `2022-05-30`, enquanto o gerador estático da dimensão tempo na Silver iniciava em `2023-01-01`. Expandimos a geração dinâmica de datas para iniciar em `2020-01-01` até `2030-12-31`, normalizando todas as FKs.
3. **Idempotência na Gold:** Substituímos as exclusões totais de tabelas (`TRUNCATE`) por comandos SQL de **Upsert** (`ON CONFLICT (numero_pedido, linha_pedido) DO UPDATE SET...`), garantindo que novas atualizações modifiquem os registros existentes mantendo as informações legadas seguras.

---

## 5. Script dos 10 Indicadores de Negócio (Camada Gold)

As queries analíticas abaixo operam diretamente sobre o Star Schema da camada `gold` para o monitoramento de KPIs:

```sql
-- 1. Faturamento Total
SELECT SUM(valor_venda) AS faturamento_total FROM gold.fato_vendas;

-- 2. Custo Total
SELECT SUM(custo_total_produto) AS custo_total FROM gold.fato_vendas;

-- 3. Lucro Total
SELECT SUM(valor_venda - custo_total_produto) AS lucro_total FROM gold.fato_vendas;

-- 4. Margem de Lucro %
SELECT 
    (SUM(valor_venda - custo_total_produto) / SUM(valor_venda)) * 100 AS margem_lucro_percentual 
FROM gold.fato_vendas;

-- 5. Faturamento do Ano Anterior (Exemplo baseado no histórico de 2022/2023)
SELECT 
    SUM(CASE WHEN t.ano = 2022 THEN f.valor_venda ELSE 0 END) AS faturamento_2022
FROM gold.fato_vendas f
JOIN gold.dim_tempo t ON f.id_tempo = t.id_tempo;

-- 6. Crescimento YoY % (Year-over-Year) de 2022 para 2023
SELECT 
    ((SUM(CASE WHEN t.ano = 2023 THEN f.valor_venda ELSE 0 END) - 
      SUM(CASE WHEN t.ano = 2022 THEN f.valor_venda ELSE 0 END)) / 
      NULLIF(SUM(CASE WHEN t.ano = 2022 THEN f.valor_venda ELSE 0 END), 0)) * 100 AS crescimento_yoy_22_23
FROM gold.fato_vendas f
JOIN gold.dim_tempo t ON f.id_tempo = t.id_tempo;

-- 7. Total de Pedidos Únicos
SELECT COUNT(DISTINCT numero_pedido) AS total_pedidos FROM gold.fato_vendas;

-- 8. Ticket Médio por Pedido
SELECT 
    SUM(valor_venda) / COUNT(DISTINCT numero_pedido) AS ticket_medio 
FROM gold.fato_vendas;

-- 9. Quantidade Total de Itens Vendidos
SELECT SUM(quantidade) AS quantidade_itens_vendidos FROM gold.fato_vendas;

-- 10. Clientes Ativos (Que efetuaram compras)
SELECT COUNT(DISTINCT id_cliente) AS clientes_ativos FROM gold.fato_vendas;
```

---

## 6. Resultados de Validação Fim-a-Fim
O pipeline local foi colocado em execução periódica contínua a cada **30 segundos** com `max_active_runs=1` para testes de estresse.
* **Carga Inicial Completa:** O agendador executou a pipeline completa a partir de bases zeradas e inseriu com sucesso **60.400** linhas na tabela de fatos `gold.fato_vendas` (todo o histórico de pedidos online da AdventureWorks).
* **Teste de Inserção OLTP:** Ao inserir um pedido no SQL Server (`SO75126`), a DAG identificou a alteração incremental em menos de 30 segundos e integrou a venda ligada ao cliente `11000` (Jon V Yang) e ao produto `707` (Sport-100 Helmet, Red) no DW.
* **Teste de Atualização OLTP:** Ao alterar atributos no SQL Server (ex: nome do produto `1000` ou sobrenome do cliente `30119`), as respectivas DAGs de dimensões sincronizaram as tabelas e o DW refletiu a alteração de imediato mantendo o total de linhas sem duplicar.
