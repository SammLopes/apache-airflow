-- DDL para a infraestrutura do Data Warehouse AdventureWorks
-- Camadas: Bronze (Raw), Silver (Trusted), Gold (Refined)

-------------------------------------------------------------
-- 1. Criação dos Schemas
-------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-------------------------------------------------------------
-- 2. Camada Bronze (Tabelas Cruas - Importação Direta dos CSVs)
-------------------------------------------------------------
DROP TABLE IF EXISTS bronze.customer;
DROP TABLE IF EXISTS bronze.person;
DROP TABLE IF EXISTS bronze.emailaddress;
DROP TABLE IF EXISTS bronze.businessentityaddress;
DROP TABLE IF EXISTS bronze.address;
DROP TABLE IF EXISTS bronze.stateprovince;
DROP TABLE IF EXISTS bronze.countryregion;
DROP TABLE IF EXISTS bronze.vpersondemographics;
DROP TABLE IF EXISTS bronze.product;
DROP TABLE IF EXISTS bronze.productsubcategory;
DROP TABLE IF EXISTS bronze.productcategory;
DROP TABLE IF EXISTS bronze.salesorderheader;
DROP TABLE IF EXISTS bronze.salesorderdetail;
DROP TABLE IF EXISTS bronze.salesterritory;
DROP TABLE IF EXISTS bronze.dim_tempo;

CREATE TABLE bronze.customer (
    customer_id VARCHAR(255),
    person_id VARCHAR(255),
    store_id VARCHAR(255),
    territory_id VARCHAR(255),
    account_number VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.person (
    business_entity_id VARCHAR(255),
    person_type VARCHAR(255),
    name_style VARCHAR(255),
    title VARCHAR(255),
    first_name VARCHAR(255),
    middle_name VARCHAR(255),
    last_name VARCHAR(255),
    suffix VARCHAR(255),
    email_promotion VARCHAR(255),
    additional_contact_info TEXT,
    demographics TEXT,
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.emailaddress (
    business_entity_id VARCHAR(255),
    email_address_id VARCHAR(255),
    email_address VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.businessentityaddress (
    business_entity_id VARCHAR(255),
    address_id VARCHAR(255),
    address_type_id VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.address (
    address_id VARCHAR(255),
    address_line1 VARCHAR(255),
    address_line2 VARCHAR(255),
    city VARCHAR(255),
    state_province_id VARCHAR(255),
    postal_code VARCHAR(255),
    spatial_location VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.stateprovince (
    state_province_id VARCHAR(255),
    state_province_code VARCHAR(255),
    country_region_code VARCHAR(255),
    is_only_state_province_flag VARCHAR(255),
    name VARCHAR(255),
    territory_id VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.countryregion (
    country_region_code VARCHAR(255),
    name VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.vpersondemographics (
    business_entity_id VARCHAR(255),
    birth_date VARCHAR(255),
    gender VARCHAR(255)
);

CREATE TABLE bronze.product (
    product_id VARCHAR(255),
    name VARCHAR(255),
    product_number VARCHAR(255),
    make_flag VARCHAR(255),
    finished_goods_flag VARCHAR(255),
    color VARCHAR(255),
    safety_stock_level VARCHAR(255),
    reorder_point VARCHAR(255),
    standard_cost VARCHAR(255),
    list_price VARCHAR(255),
    size VARCHAR(255),
    size_unit_measure_code VARCHAR(255),
    weight_unit_measure_code VARCHAR(255),
    weight VARCHAR(255),
    days_to_manufacture VARCHAR(255),
    product_line VARCHAR(255),
    class VARCHAR(255),
    style VARCHAR(255),
    product_subcategory_id VARCHAR(255),
    product_model_id VARCHAR(255),
    sell_start_date VARCHAR(255),
    sell_end_date VARCHAR(255),
    discontinued_date VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.productsubcategory (
    product_subcategory_id VARCHAR(255),
    product_category_id VARCHAR(255),
    name VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.productcategory (
    product_category_id VARCHAR(255),
    name VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.salesorderheader (
    sales_order_id VARCHAR(255),
    revision_number VARCHAR(255),
    order_date VARCHAR(255),
    due_date VARCHAR(255),
    ship_date VARCHAR(255),
    status VARCHAR(255),
    online_order_flag VARCHAR(255),
    sales_order_number VARCHAR(255),
    purchase_order_number VARCHAR(255),
    account_number VARCHAR(255),
    customer_id VARCHAR(255),
    sales_person_id VARCHAR(255),
    territory_id VARCHAR(255),
    bill_to_address_id VARCHAR(255),
    ship_to_address_id VARCHAR(255),
    ship_method_id VARCHAR(255),
    credit_card_id VARCHAR(255),
    credit_card_approval_code VARCHAR(255),
    currency_rate_id VARCHAR(255),
    sub_total VARCHAR(255),
    tax_amt VARCHAR(255),
    freight VARCHAR(255),
    total_due VARCHAR(255),
    comment VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.salesorderdetail (
    sales_order_id VARCHAR(255),
    sales_order_detail_id VARCHAR(255),
    carrier_tracking_number VARCHAR(255),
    order_qty VARCHAR(255),
    product_id VARCHAR(255),
    special_offer_id VARCHAR(255),
    unit_price VARCHAR(255),
    unit_price_discount VARCHAR(255),
    line_total VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.salesterritory (
    territory_id VARCHAR(255),
    name VARCHAR(255),
    country_region_code VARCHAR(255),
    "group" VARCHAR(255),
    sales_ytd VARCHAR(255),
    sales_last_year VARCHAR(255),
    cost_ytd VARCHAR(255),
    cost_last_year VARCHAR(255),
    rowguid VARCHAR(255),
    modified_date VARCHAR(255)
);

CREATE TABLE bronze.dim_tempo (
    id_tempo VARCHAR(255),
    data VARCHAR(255),
    dia VARCHAR(255),
    nome_dia VARCHAR(255),
    mes VARCHAR(255),
    nome_mes VARCHAR(255),
    trimestre VARCHAR(255),
    ano VARCHAR(255)
);

-------------------------------------------------------------
-- 3. Camada Silver (Dados Tipados e Padronizados)
-------------------------------------------------------------
DROP TABLE IF EXISTS silver.fato_vendas;
DROP TABLE IF EXISTS silver.dim_territorio_vendas;
DROP TABLE IF EXISTS silver.dim_produto;
DROP TABLE IF EXISTS silver.dim_subcategoria_produto;
DROP TABLE IF EXISTS silver.dim_categoria_produto;
DROP TABLE IF EXISTS silver.dim_tempo;
DROP TABLE IF EXISTS silver.dim_cliente;

CREATE TABLE silver.dim_cliente (
    id_cliente INT,
    nome_cliente VARCHAR(150),
    email VARCHAR(100),
    genero CHAR(1),
    data_nascimento DATE,
    endereco VARCHAR(100),
    cidade VARCHAR(50),
    estado VARCHAR(50),
    pais VARCHAR(50),
    codigo_postal VARCHAR(20)
);

CREATE TABLE silver.dim_tempo (
    id_tempo INT,
    data DATE,
    dia INT,
    nome_dia VARCHAR(50),
    mes INT,
    nome_mes VARCHAR(50),
    trimestre INT,
    ano INT
);

CREATE TABLE silver.dim_produto (
    id_produto INT,
    id_subcategoria INT,
    nome_produto VARCHAR(100),
    custo_padrao NUMERIC(15, 4),
    cor VARCHAR(30),
    preco_lista NUMERIC(15, 4),
    tamanho VARCHAR(30)
);

CREATE TABLE silver.dim_subcategoria_produto (
    id_subcategoria INT,
    nome_subcategoria VARCHAR(100),
    id_categoria INT
);

CREATE TABLE silver.dim_categoria_produto (
    id_categoria INT,
    nome_categoria VARCHAR(100)
);

CREATE TABLE silver.dim_territorio_vendas (
    id_territorio INT,
    regiao_territorio VARCHAR(50),
    pais_territorio VARCHAR(50),
    grupo_territorio VARCHAR(50)
);

CREATE TABLE silver.fato_vendas (
    id_produto INT,
    id_cliente INT,
    id_tempo INT,
    id_territorio INT,
    numero_pedido VARCHAR(20),
    linha_pedido INT,
    quantidade INT,
    preco_unitario NUMERIC(15, 4),
    custo_total_produto NUMERIC(15, 4),
    valor_venda NUMERIC(15, 4)
);

-------------------------------------------------------------
-- 4. Camada Gold (Star Schema com Restrições PK/FK)
-------------------------------------------------------------
DROP TABLE IF EXISTS gold.fato_vendas;
DROP TABLE IF EXISTS gold.dim_territorio_vendas;
DROP TABLE IF EXISTS gold.dim_produto;
DROP TABLE IF EXISTS gold.dim_subcategoria_produto;
DROP TABLE IF EXISTS gold.dim_categoria_produto;
DROP TABLE IF EXISTS gold.dim_tempo;
DROP TABLE IF EXISTS gold.dim_cliente;

CREATE TABLE gold.dim_cliente (
    id_cliente INT PRIMARY KEY,
    nome_cliente VARCHAR(150) NOT NULL,
    email VARCHAR(100),
    genero CHAR(1),
    data_nascimento DATE,
    endereco VARCHAR(100),
    cidade VARCHAR(50),
    estado VARCHAR(50),
    pais VARCHAR(50),
    codigo_postal VARCHAR(20)
);

CREATE TABLE gold.dim_tempo (
    id_tempo INT PRIMARY KEY,
    data DATE NOT NULL,
    dia INT NOT NULL,
    nome_dia VARCHAR(50) NOT NULL,
    mes INT NOT NULL,
    nome_mes VARCHAR(50) NOT NULL,
    trimestre INT NOT NULL,
    ano INT NOT NULL
);

CREATE TABLE gold.dim_categoria_produto (
    id_categoria INT PRIMARY KEY,
    nome_categoria VARCHAR(100) NOT NULL
);

CREATE TABLE gold.dim_subcategoria_produto (
    id_subcategoria INT PRIMARY KEY,
    nome_subcategoria VARCHAR(100) NOT NULL,
    id_categoria INT,
    FOREIGN KEY (id_categoria) REFERENCES gold.dim_categoria_produto(id_categoria)
);

CREATE TABLE gold.dim_produto (
    id_produto INT PRIMARY KEY,
    id_subcategoria INT,
    nome_produto VARCHAR(100) NOT NULL,
    custo_padrao NUMERIC(15, 4),
    cor VARCHAR(30),
    preco_lista NUMERIC(15, 4),
    tamanho VARCHAR(30),
    FOREIGN KEY (id_subcategoria) REFERENCES gold.dim_subcategoria_produto(id_subcategoria)
);

CREATE TABLE gold.dim_territorio_vendas (
    id_territorio INT PRIMARY KEY,
    regiao_territorio VARCHAR(50) NOT NULL,
    pais_territorio VARCHAR(50) NOT NULL,
    grupo_territorio VARCHAR(50) NOT NULL
);

CREATE TABLE gold.fato_vendas (
    id_produto INT NOT NULL,
    id_cliente INT NOT NULL,
    id_tempo INT NOT NULL,
    id_territorio INT NOT NULL,
    numero_pedido VARCHAR(20) NOT NULL,
    linha_pedido INT NOT NULL,
    quantidade INT NOT NULL,
    preco_unitario NUMERIC(15, 4) NOT NULL,
    custo_total_produto NUMERIC(15, 4) NOT NULL,
    valor_venda NUMERIC(15, 4) NOT NULL,
    PRIMARY KEY (numero_pedido, linha_pedido),
    FOREIGN KEY (id_produto) REFERENCES gold.dim_produto(id_produto),
    FOREIGN KEY (id_cliente) REFERENCES gold.dim_cliente(id_cliente),
    FOREIGN KEY (id_tempo) REFERENCES gold.dim_tempo(id_tempo),
    FOREIGN KEY (id_territorio) REFERENCES gold.dim_territorio_vendas(id_territorio)
);

-- Índices recomendados para otimização de consultas na camada Gold
CREATE INDEX idx_fato_vendas_tempo ON gold.fato_vendas(id_tempo);
CREATE INDEX idx_fato_vendas_produto ON gold.fato_vendas(id_produto);
CREATE INDEX idx_fato_vendas_cliente ON gold.fato_vendas(id_cliente);
