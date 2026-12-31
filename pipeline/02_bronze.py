# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Bronze: raw files into Delta tables
# MAGIC Auto Loader remembers which files it has read, so each file is loaded once. Nothing is cleaned here.

# COMMAND ----------
from pyspark.sql import functions as F
base, bronze = "/Volumes/workspace/battery_bronze/landing", "workspace.battery_bronze"

def load(reader, folder, table):
    (reader.load(f"{base}/{folder}")
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
        .writeStream.option("checkpointLocation", f"{base}/_state/{table}")
        .trigger(availableNow=True).toTable(f"{bronze}.{table}").awaitTermination())
    print(table, spark.table(f"{bronze}.{table}").count(), "rows")

# COMMAND ----------
load(spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").option("header", "true")
     .schema("country string, iso3 string, ts_utc string, ts_local string, price string"), "prices", "prices_raw")

# COMMAND ----------
load(spark.readStream.format("cloudFiles").option("cloudFiles.format", "text").option("wholetext", "true")
     .schema("value string").option("pathGlobFilter", "*.json"), "grid", "grid_raw")

# COMMAND ----------
load(spark.readStream.format("cloudFiles").option("cloudFiles.format", "text").option("wholetext", "true")
     .schema("value string").option("pathGlobFilter", "*.json"), "weather", "weather_raw")

# COMMAND ----------
load(spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").option("header", "true")
     .schema("month string, gas_usd_mmbtu string"), "gas", "gas_raw")
