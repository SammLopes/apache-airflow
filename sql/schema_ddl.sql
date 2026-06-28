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
DROP TABLE IF EXISTS bronze.fato_vendas;
DROP TABLE IF EXISTS bronze.dim_territorio_vendas;
DROP TABLE IF EXISTS bronze.dim_produto;
DROP TABLE IF EXISTS bronze.dim_subcategoria_produto;
DROP TABLE IF EXISTS bronze.dim_categoria_produto;
DROP TABLE IF EXISTS bronze.dim_tempo;
DROP TABLE IF EXISTS bronze.dim_cliente;

CREATE TABLE bronze.dim_cliente (
    id_cliente VARCHAR(255),
    nome_cliente VARCHAR(255),
    email VARCHAR(255),
    genero VARCHAR(255),
    data_nascimento VARCHAR(255)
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

CREATE TABLE bronze.dim_produto (
    id_produto VARCHAR(255),
    id_subcategoria VARCHAR(255),
    nome_produto VARCHAR(255),
    custo_padrao VARCHAR(255),
    cor VARCHAR(255),
    preco_lista VARCHAR(255),
    tamanho VARCHAR(255)
);

CREATE TABLE bronze.dim_subcategoria_produto (
    id_subcategoria VARCHAR(255),
    nome_subcategoria VARCHAR(255),
    id_categoria VARCHAR(255)
);

CREATE TABLE bronze.dim_categoria_produto (
    id_categoria VARCHAR(255),
    nome_categoria VARCHAR(255)
);

CREATE TABLE bronze.dim_territorio_vendas (
    id_territorio VARCHAR(255),
    regiao_territorio VARCHAR(255),
    pais_territorio VARCHAR(255),
    grupo_territorio VARCHAR(255)
);

CREATE TABLE bronze.fato_vendas (
    id_produto VARCHAR(255),
    id_cliente VARCHAR(255),
    id_tempo VARCHAR(255),
    id_territorio VARCHAR(255),
    numero_pedido VARCHAR(255),
    linha_pedido VARCHAR(255),
    quantidade VARCHAR(255),
    preco_unitario VARCHAR(255),
    custo_total_produto VARCHAR(255),
    valor_venda VARCHAR(255)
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
    data_nascimento DATE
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
    data_nascimento DATE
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
