# Sales Lakehouse — Arquitetura Medalhão com Delta Lake no Databricks

Pipeline de Engenharia de Dados desenvolvido no **Databricks** com **PySpark**, **Spark SQL**, **Unity Catalog (Volumes)** e **Delta Lake**, implementando a arquitetura Medalhão (*Landing Zone → Bronze → Silver → Gold*) e modelagem dimensional **Star Schema** com suporte a **carga incremental**.

Projeto desenvolvido em grupo na **Pós-Graduação em Engenharia de Dados — Universidade de Fortaleza (Unifor)**.

## 🏗️ Arquitetura do Pipeline

```mermaid
flowchart LR
    A[(GitHub Raw CSV<br/>dados_2011.csv)] --> B[001_Importando_arquivos.py<br/><b>Landing Zone</b><br/>Volume Unity Catalog]
    B --> C[002_Load_Bronze.py<br/><b>Camada Bronze</b><br/>Parquet + schema explícito]
    C --> D[003_Transformacao_Silver.py<br/><b>Camada Silver</b><br/>Limpeza e enriquecimento]
    D --> E[004_Load_Gold_Delta.py<br/><b>Camada Gold</b><br/>Star Schema Delta]
    D --> F[005_Load_Gold_Delta_Incremental.py<br/><b>Camada Gold Incremental</b><br/>Append + mergeSchema]
    E --> G[006_Criacao_Tabelas_Delta.py<br/><b>Catálogo SQL</b><br/>Database lhdw_vendas]
    F --> G
```

## 🛠️ Stack e otimizações aplicadas

- **Databricks e Unity Catalog Volumes:** organização do armazenamento em `/Volumes/lhdw/` (landingzone, bronze, silver e gold).
- **PySpark e Spark SQL:** tuning de sessão com Adaptive Query Execution (`spark.sql.adaptive.enabled = true`), compressão Snappy, `maxPartitionBytes = 128MB` e broadcast joins na construção da tabela fato.
- **Delta Lake:** armazenamento ACID na camada Gold, suporte a evolução de esquema (`mergeSchema`) e carga incremental baseada na maior data de venda (`max(DataVenda)`).
- **Modelagem dimensional (Star Schema):** geração de chaves substitutas (surrogate keys) com `monotonically_increasing_id()` e particionamento da tabela fato por ano e mês.

## 🚀 Como executar

1. Crie o catálogo/schema e os Volumes correspondentes no Databricks (`/Volumes/lhdw/landingzone`, `bronze`, `silver` e `gold`).
2. Importe os arquivos `.py` deste repositório para o seu workspace Databricks.
3. Execute os notebooks na ordem sequencial:
   - `001_Importando_arquivos.py` — download do CSV de origem para a Landing Zone
   - `002_Load_Bronze.py` — carga Bronze em Parquet com schema explícito
   - `003_Transformacao_Silver.py` — limpeza e enriquecimento na Silver
   - `004_Load_Gold_Delta.py` — construção do Star Schema em Delta Lake
   - `005_Load_Gold_Delta_Incremental.py` — carga incremental da Gold
   - `006_Criacao_Tabelas_Delta.py` — registro das tabelas Delta no catálogo SQL

## 👥 Créditos

Projeto desenvolvido em grupo na Pós-Graduação em Engenharia de Dados — Universidade de Fortaleza (Unifor).

- Amanda Ferreira — [GitHub](https://github.com/Amanda2F) · [LinkedIn](https://linkedin.com/in/amanda-fferreira)
- Arthur Natureza - [GitHub](https://github.com/arthurnatureza) · [LinkedIn](https://www.linkedin.com/in/arthurnatureza)
- Carina Timbó - [GitHub](https://github.com/carinatimbo) · [LinkedIn](https://www.linkedin.com/in/data-engineer-carina-timbo)
