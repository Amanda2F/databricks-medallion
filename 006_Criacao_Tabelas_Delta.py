# Databricks notebook source
# MAGIC %md
# MAGIC ###Criando Banco de dados (lhdw_vendas)

# COMMAND ----------

# Criar o banco de dados
spark.sql("CREATE DATABASE IF NOT EXISTS lhdw_vendas")

# Usar o banco de dados
spark.sql("USE lhdw_vendas")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Criando tabelas Delta

# COMMAND ----------

# Cria a tabela no catálogo selecionando diretamente o caminho Delta no Volume
spark.sql("""
    CREATE TABLE IF NOT EXISTS lhdw_vendas.dim_produto
    USING DELTA
    AS SELECT * FROM delta.`/Volumes/lhdw/gold/vendas_delta/dim_produto`
""")

# Verifica as tabelas no banco
spark.sql("SHOW TABLES IN lhdw_vendas").show()

# COMMAND ----------

# Cria a tabela no catálogo selecionando diretamente o caminho Delta no Volume
spark.sql("""
    CREATE TABLE IF NOT EXISTS lhdw_vendas.dim_categoria
    USING DELTA
    AS SELECT * FROM delta.`/Volumes/lhdw/gold/vendas_delta/dim_categoria`
""")

# Verifica as tabelas no banco
spark.sql("SHOW TABLES IN lhdw_vendas").show()

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS lhdw_vendas.dim_segmento
    USING DELTA
    AS SELECT * FROM delta.`/Volumes/lhdw/gold/vendas_delta/dim_segmento`
""")

# Verifica as tabelas no banco
spark.sql("SHOW TABLES IN lhdw_vendas").show()

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS lhdw_vendas.dim_fabricante
    USING DELTA
    AS SELECT * FROM delta.`/Volumes/lhdw/gold/vendas_delta/dim_fabricante`
""")

# Verifica as tabelas no banco
spark.sql("SHOW TABLES IN lhdw_vendas").show()

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS lhdw_vendas.dim_geografia
    USING DELTA
    AS SELECT * FROM delta.`/Volumes/lhdw/gold/vendas_delta/dim_geografia`
""")

# Verifica as tabelas no banco
spark.sql("SHOW TABLES IN lhdw_vendas").show()

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS lhdw_vendas.dim_cliente
    USING DELTA
    AS SELECT * FROM delta.`/Volumes/lhdw/gold/vendas_delta/dim_cliente`
""")

# Verifica as tabelas no banco
spark.sql("SHOW TABLES IN lhdw_vendas").show()

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS lhdw_vendas.fato_vendas
    USING DELTA
    AS SELECT * FROM delta.`/Volumes/lhdw/gold/vendas_delta/fato_vendas`
""")

# Verifica as tabelas no banco
spark.sql("SHOW TABLES IN lhdw_vendas").show()

# COMMAND ----------

import gc

# Coletar lixo após operações pesadas para liberar memória
gc.collect()

# COMMAND ----------

