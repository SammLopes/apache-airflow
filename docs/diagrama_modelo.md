# Diagrama de Modelagem Multidimensional (Star/Snowflake Schema)

Este documento ilustra o modelo de dados dimensional para a base AdventureWorks DW, estruturado com tabelas e atributos traduzidos para o português e otimizado para o cálculo dos 10 indicadores de negócio.

O modelo central é um **Star Schema** (Modelo Estrela), no qual a tabela de fatos `fato_vendas` se conecta diretamente às dimensões. As tabelas de categorias e subcategorias de produtos estão disponíveis para detalhamento e enriquecimento da dimensão de produtos (`dim_produto`).

```mermaid
erDiagram
    fato_vendas {
        VARCHAR numero_pedido PK
        INT linha_pedido PK
        INT id_produto FK
        INT id_cliente FK
        INT id_tempo FK
        INT id_territorio FK
        INT quantidade
        DECIMAL preco_unitario
        DECIMAL custo_total_produto
        DECIMAL valor_venda
    }

    dim_cliente {
        INT id_cliente PK
        VARCHAR nome_cliente
        VARCHAR email
        VARCHAR genero
        DATE data_nascimento
        VARCHAR endereco
        VARCHAR cidade
        VARCHAR estado
        VARCHAR pais
        VARCHAR codigo_postal
    }

    dim_tempo {
        INT id_tempo PK
        DATE data
        INT dia
        VARCHAR nome_dia
        INT mes
        VARCHAR nome_mes
        INT trimestre
        INT ano
    }

    dim_produto {
        INT id_produto PK
        INT id_subcategoria FK
        VARCHAR nome_produto
        DECIMAL custo_padrao
        VARCHAR cor
        DECIMAL preco_lista
        VARCHAR tamanho
    }

    dim_subcategoria_produto {
        INT id_subcategoria PK
        VARCHAR nome_subcategoria
        INT id_categoria FK
    }

    dim_categoria_produto {
        INT id_categoria PK
        VARCHAR nome_categoria
    }

    dim_territorio_vendas {
        INT id_territorio PK
        VARCHAR regiao_territorio
        VARCHAR pais_territorio
        VARCHAR grupo_territorio
    }

    %% Relacionamentos da Tabela Fato (Estrela)
    fato_vendas }o--|| dim_cliente : "id_cliente"
    fato_vendas }o--|| dim_tempo : "id_tempo"
    fato_vendas }o--|| dim_produto : "id_produto"
    fato_vendas }o--|| dim_territorio_vendas : "id_territorio"

    %% Relacionamentos da Dimensão de Produto (Snowflake / Extensão)
    dim_produto }o--|| dim_subcategoria_produto : "id_subcategoria"
    dim_subcategoria_produto }o--|| dim_categoria_produto : "id_categoria"
```

## Descrição do Modelo

### Tabela Fato
*   **`fato_vendas`**: Contém os fatos e métricas transacionais das vendas efetuadas pela internet. A granularidade do registro é de **linha de item de pedido** (`numero_pedido` + `linha_pedido`).

### Tabelas de Dimensão
*   **`dim_cliente`**: Armazena as informações descritivas dos clientes (nome completo unificado, e-mail, gênero, data de nascimento e endereço residencial completo: logradouro, cidade, estado, país e código postal).
*   **`dim_tempo`**: Dimensão de calendário com chaves numéricas, datas completas e divisões em dia, mês, trimestre e ano para habilitar análises temporais históricas (ex: comparações YoY).
*   **`dim_produto`**: Contém os dados dos produtos vendidos. Pode ser enriquecida usando as tabelas de subcategoria e categoria.
*   **`dim_subcategoria_produto`**: Subcategorias de produtos (ex: "Mountain Bikes", "Road Bikes").
*   **`dim_categoria_produto`**: Categorias principais dos produtos (ex: "Bikes", "Clothing").
*   **`dim_territorio_vendas`**: Armazena a informação regional de vendas (país, região geográfica e grupo).
