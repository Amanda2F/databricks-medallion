# Databricks notebook source
# MAGIC %md
# MAGIC **1. Configurações Iniciais e Importações**
# MAGIC
# MAGIC Aqui está um exemplo de um notebook em PySpark para implementar a arquitetura Medallion com as camadas Bronze, Silver e Gold, utilizando Databricks e Delta Lake. Este exemplo segue as boas práticas de desenvolvimento e performance, incluindo a criação de surrogate keys (chaves substitutas) para as dimensões e otimização da tabela de fatos na camada Gold.
# MAGIC
# MAGIC **Explicações:**
# MAGIC
# MAGIC - Importar bibliotecas e funções necessárias.
# MAGIC - Definir os caminhos de arquivo para as camadas Bronze, Silver e Gold.
# MAGIC - Configurar as definições do Spark para um desempenho ótimo, como partições de shuffle automático.

# COMMAND ----------

# Importar as bibliotecas necessárias
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Iniciar a SparkSession com configurações otimizadas
spark = SparkSession.builder \
    .appName("Load Data Bronze") \
    .config("spark.sql.shuffle.partitions", "200")  \
    .config("spark.sql.files.maxPartitionBytes", "128MB") \
    .config("spark.sql.parquet.compression.codec", "snappy") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

# Define um número fixo de partições para shuffle, melhorando o paralelismo                 
# Define o tamanho máximo de partições para evitar muitos arquivos pequenos        
# Usa o codec Snappy para compressão rápida, otimizando tempo de leitura e escrita    
# Habilita otimizações adaptativas, ajustando o número de partições dinamicamente com base no tamanho dos dados

# Definir caminhos de armazenamento no Data Lake
lz_path_in = "/Volumes/lhdw/landingzone/vendas/processar"
lz_path_out = "/Volumes/lhdw/landingzone/vendas/processado"
bronze_path = "/Volumes/lhdw/bronze/vendas"



# COMMAND ----------

# MAGIC %md
# MAGIC **Justificativa:**
# MAGIC
# MAGIC - **spark.sql.shuffle.partitions**: Define o número de partições para operações que envolvem shuffle (como joins e agregações). Escolher um valor fixo, como 200, garante que o cluster trabalhe de forma paralela de maneira eficiente.
# MAGIC
# MAGIC Um cálculo comum para o número de partições é o seguinte:
# MAGIC
# MAGIC _`número de partições = número de núcleos de CPU * 2 ou 3`_
# MAGIC
# MAGIC Isso ajuda a garantir que o Spark use todos os núcleos disponíveis.
# MAGIC - **spark.sql.files.maxPartitionByte**s: Definimos o tamanho máximo dos arquivos particionados para evitar a criação de muitos arquivos pequenos, o que prejudicaria a performance de leitura e escrita.
# MAGIC - **spark.sql.parquet.compression.codec**: Snappy é uma escolha comum para Parquet, pois oferece uma boa combinação de compressão rápida e descompressão eficiente.
# MAGIC - **spark.sql.adaptive.enabled**: A otimização adaptativa ajusta o plano de execução conforme o tamanho dos dados, melhorando o desempenho automaticamente.

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC **2. Camada Bronze: Ingestão de Dados Brutos**
# MAGIC
# MAGIC A camada Bronze armazena dados brutos com formato parquet, sem transformações significativas. Aqui vamos simplesmente gravar os dados brutos como parquet.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Criando um Schema para dados brutos

# COMMAND ----------

# Definir o esquema dos dados brutos
schema_lz = StructType([
    StructField("IDProduto", IntegerType(), True),
    StructField("Data", DateType(), True),
    StructField("IDCliente", IntegerType(), True),
    StructField("IDCampanha", IntegerType(), True),
    StructField("Unidades", IntegerType(), True),
    StructField("Produto", StringType(), True),
    StructField("Categoria", StringType(), True),
    StructField("Segmento", StringType(), True),
    StructField("IDFabricante", IntegerType(), True),
    StructField("Fabricante", StringType(), True),
    StructField("CustoUnitario", DoubleType(), True),
    StructField("PrecoUnitario", DoubleType(), True),
    StructField("CodigoPostal", StringType(), True),
    StructField("EmailNome", StringType(), True),
    StructField("Cidade", StringType(), True),
    StructField("Estado", StringType(), True),
    StructField("Regiao", StringType(), True),
    StructField("Distrito", StringType(), True),
    StructField("Pais", StringType(), True)
])

# Leitura dos dados e adição da coluna nome do arquivo usando os metadados nativos do Unity Catalog
df_vendas = (
    spark.read.option("header", "true")
    .schema(schema_lz)
    .csv(lz_path_in)
    .withColumn("filename", col("_metadata.file_name"))
)

distinct_filenames = df_vendas.select("filename").distinct()

# Exibindo o DataFrame para verificar a leitura correta dos dados
display(df_vendas)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Apresentando os arquivos lidos

# COMMAND ----------


display(distinct_filenames)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Salvar/Persistir dados na camada Bronze
# MAGIC
# MAGIC Os dados serão salvos de forma particionada **Ano e Mês**

# COMMAND ----------

# Escrever a tabela no formato Parquet, particionando por DataVenda (ano e mês)
df_vendas.withColumn("Ano", year("Data")) \
             .withColumn("Mes", month("Data")) \
             .write.mode("overwrite").partitionBy("Ano", "Mes").parquet(bronze_path)

# Apresentando o DataFrame
#display(df_vendas)

# COMMAND ----------

# MAGIC %md
# MAGIC **Justificativas:**
# MAGIC
# MAGIC - Lê os dados brutos a partir de um arquivo CSV na landing zone e escreve esses dados no formato Parquet na camada Bronze.
# MAGIC - O Parquet é escolhido pelo seu suporte a colunas e sua eficiência tanto em termos de espaço quanto em desempenho de leitura e escrita.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Mover os arquivos processados para pasta processado

# COMMAND ----------

from pyspark.sql import functions as F

# Mover os arquivos processados para o caminho lz_path_out
# Nota: A operação de mover arquivos diretamente não é suportada pelo DataFrame API do Spark.
#       É necessário utilizar o dbutils.fs.mv para mover os arquivos manualmente após o processamento.


# Primeiro, verifique se há arquivos a serem movidos
if distinct_filenames.select("filename").distinct().count() > 0:
    filenames = distinct_filenames.select("filename").distinct().collect()

    for row in filenames:
        src_path = row.filename
        dbutils.fs.mv(lz_path_in + "/" + src_path, lz_path_out)


# COMMAND ----------

# MAGIC %md
# MAGIC ####Evidências

# COMMAND ----------

# MAGIC %fs ls /Volumes/lhdw/landingzone/vendas/processar

# COMMAND ----------

# MAGIC %fs ls /Volumes/lhdw/landingzone/vendas/processado

# COMMAND ----------

# MAGIC %fs ls /Volumes/lhdw/bronze/vendas/Ano=2011/Mes=11

# COMMAND ----------

# MAGIC %md
# MAGIC ### A opção de gravar dados no modo "append" 
# MAGIC
# MAGIC Permite adicionar novos dados a um arquivo existente, sem substituir ou excluir os dados já presentes. 
# MAGIC
# MAGIC No caso específico do código fornecido, a linha de código comentada `df_vendas.withColumn("Ano", year("Data")) \ .withColumn("Mes", month("Data")) \ .write.mode("append").partitionBy("Ano", "Mes").parquet(bronze_path)` indica que os dados do DataFrame `df_vendas` serão adicionados ao arquivo Parquet existente no caminho `bronze_path`, mantendo a estrutura de particionamento por ano e mês.
# MAGIC
# MAGIC Essa opção é útil quando se deseja adicionar novos dados a um conjunto de dados já existente, como por exemplo, quando novas vendas são registradas e precisam ser incorporadas ao conjunto de dados de vendas existente.

# COMMAND ----------

#df_vendas.withColumn("Ano", year("Data")) \
#         .withColumn("Mes", month("Data")) \
#         .write.mode("append").partitionBy("Ano", "Mes").parquet(bronze_path)