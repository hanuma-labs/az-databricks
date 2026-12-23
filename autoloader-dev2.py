# Databricks notebook source
dbutils.widgets.text("catalog_name","")
dbutils.widgets.text("schema_name","")
dbutils.widgets.text("table_name","")
dbutils.widgets.text("storage_account","")
dbutils.widgets.text("container_name","")
dbutils.widgets.text("folder_name","")



# COMMAND ----------

catalog_name=dbutils.widgets.get("catalog_name")
schema_name=dbutils.widgets.get("schema_name")
table_name=dbutils.widgets.get("table_name")
storage_account=dbutils.widgets.get("storage_account")
container_name=dbutils.widgets.get("container_name")
folder_name=dbutils.widgets.get("folder_name")



# COMMAND ----------

from pyspark.sql.functions import input_file_name

bronze_table_path = f"{catalog_name}.{schema_name}.{table_name}"

checkpoint_path = f"dbfs:/Volumes/{catalog_name}/{schema_name}/metadata/checkpoints/{table_name}"

path = f"abfss://{container_name}@{storage_account}.dfs.core.windows.net/{folder_name}"

# abfss://raw@projectonestoragegen2.dfs.core.windows.net/appointment
# abfss://raw/appointment@projectonestoragegen2.dfs.core.windows.net has invalid authority.
# Invalid URI abfss://raw@projectonestoragegen2/appointment.dfs.core.windows.net - account name is not fully qualified.


if(spark.catalog.tableExists('bronze_table_path')):
    includeExistingFiles_value="False"
else:
    includeExistingFiles_value="True"


# Read data from adlsgen2 container using AutoLoader
df = (
    spark.readStream.format("cloudFiles")
    .option(
        "cloudFiles.format", "csv"
    )  # Change format as needed (csv, json, parquet, etc.)
    .option(
        "cloudFiles.inferSchema", "true"
    )  # Set to "false" if using a predefined schema
    .option("cloudFiles.schemaLocation", checkpoint_path)
    .option("cloudFiles.includeExistingFiles", includeExistingFiles_value)
    .load(path)
    .withColumn("source_file", input_file_name())
)

# Write data to Bronze Delta Table in append mode
(
    df.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(once=True)
    .toTable(f'{bronze_table_path}')
    .awaitTermination()
    
)
