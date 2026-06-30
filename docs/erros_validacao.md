# Relatório de Erros e Resoluções no Desenvolvimento do Pipeline Incremental

Este documento descreve detalhadamente os erros técnicos encontrados durante a fase de testes e validação da transição para o pipeline incremental (camadas Bronze, Silver e Gold) e suas respectivas soluções.

---

## Tabela Resumo dos Erros

| Erro / Sintoma | Camada Afetada | Causa Raiz | Correção |
| :--- | :--- | :--- | :--- |
| `ValueError: unconverted data remains...` | **Silver** (Transformação Fato) | Data do pedido do novo registro inserido no SQL Server continha milissegundos, incompatível com o formato estrito de conversão. | Uso de `pd.to_datetime(..., format='mixed')`. |
| `DatabaseError: Conversion failed when converting date...` | **Bronze** (Ingestão de Vendas) | String do watermark obtida do Postgres possuía 6 casas decimais (microssegundos). O SQL Server rejeitou na cláusula `WHERE`. | Normalização da string de data para 3 casas decimais (milissegundos) via fatiamento de string. |
| `ForeignKeyViolation: Key (id_tempo)=(20260628) is not present...` | **Gold** (Carga da Fato) | Nova venda teste possuía data de 2026, porém a dimensão estática de tempo possuía registros apenas até 2023. | Expansão dinâmica da tabela de datas de `dim_tempo` até o ano de 2030. |

---

## Detalhamento Técnico e Correções de Código

### 1. Erro de Formato de Data Incompatível no Pandas

#### Sintoma
Falha na task `load_fato_vendas` da DAG `silver_load` com a seguinte exceção:
```
ValueError: unconverted data remains when parsing with format "%Y-%m-%d %H:%M:%S": ".580000"
```

#### Causa Raiz
A função de carregamento lia a coluna `order_date` da camada Bronze como string. O registro inserido no SQL Server possuía milissegundos (`.580000`). A conversão estrita do Pandas falhou por não conseguir inferir de forma consistente o formato devido a diferenças de precisão decimal entre registros novos e legados.

#### Solução
Alteração do método de conversão de data para utilizar a inferência híbrida (`format='mixed'`) do Pandas.

```python
# Código corrigido em dags/prata/silver_load.py
df_final['id_tempo'] = pd.to_datetime(df['order_date'], format='mixed').dt.strftime('%Y%m%d').astype(int)
```

---

### 2. Falha de Conversão de Tipo de Data no SQL Server (Filtro Watermark)

#### Sintoma
Falha na task `ingest_salesorderheader` da DAG `bronze_sales` ao rodar a query incremental no SQL Server:
```
pymssql.exceptions.OperationalError: (241, b'Conversion failed when converting date and/or time from character string.DB-Lib error message 20018, severity 16')
```

#### Causa Raiz
A consulta SQL para buscar a maior data de modificação existente no PostgreSQL retornava uma string de data com 6 dígitos de precisão para microssegundos (ex: `'2026-06-28 22:24:36.580000'`). Ao injetar essa string na query SQL executada contra o banco OLTP SQL Server (`ModifiedDate > '...'`), o driver de conexão falhava porque o tipo de dados `DATETIME` do SQL Server suporta precisão de apenas 3 dígitos (milissegundos).

#### Solução
Conversão dinâmica da data de watermark retornada do Postgres para um objeto datetime em Python e formatação forçada com fatiamento das últimas 3 casas decimais.

```python
# Código corrigido em dags/bronze/bronze_sales.py
if isinstance(max_date, str):
    import pandas as pd
    max_date = pd.to_datetime(max_date)
max_date_str = max_date.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
```

---

### 3. Violação de Integridade Referencial (Chave Estrangeira Órfã)

#### Sintoma
Falha na inserção física da tabela `fato_vendas` na camada Gold com o seguinte erro:
```
psycopg2.errors.ForeignKeyViolation: insert or update on table "fato_vendas" violates foreign key constraint "fato_vendas_id_tempo_fkey"
DETAIL: Key (id_tempo)=(20260628) is not present in table "dim_tempo".
```

#### Causa Raiz
A tabela `gold.fato_vendas` possui uma constraint de chave estrangeira (`FK`) apontando para `gold.dim_tempo`. O novo pedido inserido no ambiente de testes possuía a data corrente (ano de 2026). Contudo, a geração de datas da dimensão tempo na Silver gerava dinamicamente registros apenas para o ano de 2023 (além do histórico legado do CSV de 2005 a 2014), resultando em uma chave órfã (`20260628`) não existente na dimensão.

#### Solução
Ampliação da janela de geração dinâmica de datas no script de carga da `dim_tempo` na camada Silver para cobrir o intervalo de 2023 até 2030, tornando a dimensão tempo resiliente a futuras inserções e testes de produção.

```python
# Código corrigido em dags/prata/silver_load.py
dates_ext = pd.date_range(start='2023-01-01', end='2030-12-31')
# ...
df_ext['ano'] = dates_ext.year
```
