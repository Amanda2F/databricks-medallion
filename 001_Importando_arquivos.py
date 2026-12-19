# Databricks notebook source
# MAGIC %md
# MAGIC ###Importar arquivos para DBFS Landingzone
# MAGIC
# MAGIC Para baixar um arquivo do GitHub e salvá-lo no Databricks, você pode seguir os passos abaixo:
# MAGIC

# COMMAND ----------

import urllib.request

# 1. URL do arquivo RAW do GitHub (ajustada para 'raw' em vez de 'blob')
url = 'https://raw.githubusercontent.com/fleyzersoares/engenharia-de-dados/main/dados_2011.csv'

# 2. Caminho de destino direto no Volume do Unity Catalog
dbfs_path = '/Volumes/lhdw/landingzone/vendas/processar/dados_2011.csv'

# 3. Download do arquivo diretamente para o Volume
urllib.request.urlretrieve(url, dbfs_path)

print(f"Arquivo baixado e salvo com sucesso em: {dbfs_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Evidência do Arquivo criado

# COMMAND ----------

dbutils.fs.ls("/Volumes/lhdw/landingzone/vendas/processar/")


# COMMAND ----------

# MAGIC %fs ls /Volumes/lhdw/landingzone/vendas/processar/