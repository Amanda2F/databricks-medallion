# Sales Lakehouse — Arquitetura Medalhão com Delta Lake no Databricks

Pipeline de Engenharia de Dados desenvolvido no **Databricks** com **PySpark**, **Spark SQL**, **Unity Catalog (Volumes)** e **Delta Lake**, implementando a arquitetura Medalhão (*Landing Zone → Bronze → Silver → Gold*) e modelagem dimensional **Star Schema** com suporte a **carga incremental**.

Projeto desenvolvido em grupo na **Pós-Graduação em Engenharia de Dados — Universidade de Fortaleza (Unifor)**.


🛠️ Stack e Otimizações Aplicadas
Databricks & Unity Catalog Volumes: Organização do armazenamento em /Volumes/lhdw/ (landingzone, bronze, silver e gold).

PySpark & Spark SQL: Tuning de sessão com Adaptive Query Execution (spark.sql.adaptive.enabled = true), compressão Snappy, maxPartitionBytes = 128MB e Broadcast Joins na construção da tabela fato.

Delta Lake: Armazenamento ACID na camada Gold, suporte a evolução de esquema (mergeSchema) e carga incremental baseada na maior data de venda (max(DataVenda)).

Modelagem Dimensional (Star Schema): Geração de chaves substitutas (Surrogate Keys) com monotonically_increasing_id() e particionamento da tabela fato por Ano e Mes.


🚀 Como Executar
Crie o catálogo/schema e os Volumes correspondentes no Databricks (/Volumes/lhdw/landingzone, bronze, silver e gold).

Importe a pasta notebooks/ no seu workspace.

Execute os notebooks em ordem sequencial (01 a 06).


👥 Créditos
Projeto desenvolvido em grupo na Pós-Graduação em Engenharia de Dados — Universidade de Fortaleza (Unifor).

Perfil: Amanda2F (GitHub)

---

## 🏗️ Arquitetura do Pipeline

```mermaid
flowchart LR
    A[(GitHub Raw CSV<br/>dados_2011.csv)] --> B[01_importando_arquivos.py<br/><b>Landing Zone</b><br/>Volume Unity Catalog]
    B --> C[02_load_bronze.py<br/><b>Camada Bronze</b><br/>Parquet + Schema explícito]
    C --> D[03_transformacao_silver.py<br/><b>Camada Silver</b><br/>Limpeza e enriquecimento]
    D --> E[04_load_gold_delta.py<br/><b>Camada Gold</b><br/>Star Schema Delta]
    D --> F[05_load_gold_delta_incremental.py<br/><b>Camada Gold Incremental</b><br/>Append + mergeSchema]
    E --> G[06_criacao_tabelas_delta.py<br/><b>Catálogo SQL</b><br/>Database lhdw_vendas]
    F --> G
