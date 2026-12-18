# Databricks notebook source

# Azure
#========
# create Storage Account
# Create Container under Storage Account
# Create Access Connector for Databricks
# Add Assign role ( IAM) under storage account -storage blob data contributor
# add access connector as the member under member identity

#Databricks
#=============
# Cluster creation - personal compute
# Create External Location in Unity Catalog using add data add container url and Access connector id
# Read real time data gen2 - Storage account using access connector
# Write data into bronze schema in Unity Catalog file format is delta

#  How it works
#  1. Storage Account (ADL Gen2) source data lives here. A Container inside it becomes the metastore root.
#  2. Access Connector for azure Databricks - A Managed identity is created for the Databricks workspace. This identity is used to access the storage account. The identity is added as a contributor to the storage account. The identity is also added as a contributor to the metastore root.
#  3. External Location - The metastore root is used to create an external location. The external location is used to access the storage account.
#  4. Read data from storage account - The external location is used to read data from the storage account. The data is read into a dataframe.
#  5. Write data into Unity Catalog - The dataframe is written into a table in Unity Catalog.

# COMMAND ----------

from pyspark.sql.functions import input_file_name, current_timestamp

# read data from storage gen1 - projectonestoragegen2 - raw container
#write the data into bronze schema under unity catalog

bronze_table_path = "projectonews.bronze.employees"
checkpoint_path = "dbfs:/Volumes/projectonews/bronze/metadata_files/checkpoint/employees"
container_name = "abfss://raw@projectonestoragegen2.dfs.core.windows.net"

if spark.catalog.tableExists(bronze_table_path):
    includeExistingFiles_Value="False"
else:
    includeExistingFiles_Value="True"

# Read data form adlsgen2 container using autoloader
df = (spark.readStream
  .format("cloudFiles")
  .option("cloudFiles.format", "csv")
  .option("cloudFiles.inferSchema", "true")
  .option("cloudFiles.schemaLocation", checkpoint_path)
  .option("cloudFiles.includeExistingFiles", includeExistingFiles_Value)
  .load(container_name)
  .withColumn("source_file", input_file_name())
  .withColumn("ingesttime", current_timestamp())
  )

# write data into employees table in bronze schema under Unity Catalog
# file format is delta
# checkpoint location is in Volume
# trigger is once
# write mode is append
(
  df.writeStream.format("delta")
  .outputMode("append")
  .option("checkpointLocation", checkpoint_path)
  .trigger(once=True)
  .toTable(f"{bronze_table_path}")
  .awaitTermination()
)

