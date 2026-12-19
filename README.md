# Lakehouse — Arquitetura Medalhão no Databricks

Pipeline de Engenharia de Dados construído no **Databricks** com **Delta Lake** e **PySpark/Spark SQL**, implementando a arquitetura Medalhão (*Bronze → Silver → Gold*).

Projeto desenvolvido em grupo durante a **Pós-Graduação em Engenharia de Dados** da **Universidade de Fortaleza (Unifor)**, com foco em ingestão, transformação, modelagem analítica e carga incremental.

🛠️ Tecnologias Utilizadas

- Databricks (Workspace & Notebooks)
- Delta Lake (armazenamento ACID e suporte a cargas incrementais)
- PySpark & Spark SQL
- Arquitetura Medalhão (Bronze, Silver e Gold)

---

## 🏗️ Arquitetura do Pipeline

```mermaid
flowchart LR
    A[(Arquivos Fonte<br/>Olist CSV)] --> B[01_importando_arquivos.py]
    B --> C[02_load_bronze.py<br/><b>Camada Bronze</b><br/>Dados brutos]
    C --> D[03_transformacao_silver.py<br/><b>Camada Silver</b><br/>Limpeza e padronização]
    D --> E[04_load_gold_delta.py<br/><b>Camada Gold</b><br/>Carga inicial Delta]
    D --> F[05_load_gold_delta_incremental.py<br/><b>Camada Gold</b><br/>Carga incremental Delta]
    E --> G[(Tabelas Delta<br/>Prontas para Analytics)]
    F --> G
    H[06_criacao_tabelas_delta.py<br/>Definição de tabelas Delta] -.-> G
