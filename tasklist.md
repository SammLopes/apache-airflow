# Checklist de Execução: Projeto Data Warehouse (AdventureWorks)

## Fase 1: Planejamento e Modelagem de Dados
- [x] **Filtrar o OLTP:** Mapear no banco AdventureWorks apenas as tabelas necessárias (ex: `SalesOrderHeader`, `SalesOrderDetail`, `Product`, `Customer`).
- [x] **Desenhar o Modelo Estrela (Star Schema):** Criar a `Fato_Vendas` e as dimensões (`Dim_Tempo`, `Dim_Cliente`, `Dim_Produto`).
- [x] **Definir a Granularidade:** Documentar que a `Fato_Vendas` terá a granularidade de "linha de item do pedido".
- [x] **Elaborar o Diagrama:** Desenhar o modelo no Draw.io/PlantUML e exportar a imagem.
- [x] **Criar o Dicionário de Dados:** Documentar os campos da camada Gold (nome, tipo, descrição).

## Fase 2: Infraestrutura no PostgreSQL
- [x] **Criar os Schemas (Medalhão):** Executar a criação dos schemas `bronze`, `silver` e `gold`.
- [x] **Criar Tabelas (DDL):** Desenvolver os scripts SQL (`CREATE TABLE`) para as três camadas.
- [x] **Garantir Integridade:** Adicionar as PKs nas dimensões e FKs na tabela Fato (camada Gold).

## Fase 3: Desenvolvimento do ETL no Apache Airflow
- [x] **Configurar Conexões:** Criar as *Connections* no Airflow para OLTP e DW.
- [x] **Desenvolver a Carga Bronze (Raw):** Criar tasks que buscam dados do OLTP filtrando pela data (`ModifiedDate` / data de corte) e inserem na `bronze`.
- [x] **Desenvolver a Carga Silver (Trusted):** Criar tasks para limpeza e padronização dos dados da `bronze` para a `silver`.
- [x] **Desenvolver a Carga Gold (Refined):** Criar tasks para processar a `silver` e popular Dimensões e Fato.
- [x] **Definir Dependências da DAG:** Configurar a ordem: `task_bronze >> task_silver >> task_gold_dim >> task_gold_fato`.
- [x] **Testar e Capturar Imagens:** Rodar a DAG com sucesso e tirar prints para o artigo.

## Fase 4: Validação e Indicadores
- [x] **Desenvolver Scripts SQL (`indicadores.sql`):**
  - [x] Faturamento Total
  - [x] Custo Total
  - [x] Lucro Total
  - [x] Margem de Lucro %
  - [x] Faturamento Ano Anterior
  - [x] Crescimento YoY %
  - [x] Total de Pedidos
  - [x] Ticket Médio
  - [x] Quantidade de Itens Vendidos
  - [x] Clientes Ativos
- [x] **Validar Resultados:** Rodar queries na camada `gold` e validar a consistência dos dados.

## Fase 5: Organização do GitHub
- [x] **Criar Repositório:** Iniciar um repositório público.
- [x] **Organizar Estrutura de Pastas:**
  - [x] `/dags/` (Código Python)
  - [x] `/sql/` (Scripts DDL e `indicadores.sql`)
  - [x] `/docs/` (Imagem do diagrama e dicionário de dados)
- [x] **Escrever o README.md:** Adicionar instruções de execução e arquitetura.

## Fase 6: Redação do Artigo Acadêmico (Padrão Unisales)
- [ ] **Configuração Geral:** Adequar margens, fontes e espaçamentos (máximo de 10 páginas).
- [ ] **Introdução:** Contexto, base AdventureWorks e objetivos.
- [ ] **Fundamentação Teórica:** Citar livros base para explicar Star Schema, ETL, Airflow e Arquitetura Medalhão.
- [ ] **Desenvolvimento (Obrigatório):**
  - [ ] Diagrama Estrela.
  - [ ] Definição da granularidade e Dicionário de Dados.
  - [ ] Explicação da Estratégia de ETL Incremental.
  - [ ] Prints da DAG e explicação das tasks.
  - [ ] Justificativa técnica das decisões de modelagem e arquitetura.
  - [ ] Link do repositório GitHub.
  - [ ] Scripts SQL dos 10 indicadores.
- [ ] **Considerações Finais:** Resumo de resultados e aprendizados técnicos.
- [ ] **Referências Bibliográficas:** Formatação ABNT.