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

