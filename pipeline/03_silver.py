# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Silver: clean hourly tables and the daily quality check

# COMMAND ----------
import os, sys
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, "/Workspace" + os.path.dirname(here))
import transforms as T
spark.conf.set("spark.sql.session.timeZone", "UTC")  # raw price times are in UTC

START = "2026-01-01"
def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"workspace.battery_silver.{name}")

save(T.silver_prices(spark.table("workspace.battery_bronze.prices_raw")), "prices")
save(T.silver_grid(spark.table("workspace.battery_bronze.grid_raw").withColumnRenamed("value", "raw")), "grid")
save(T.market_hours(spark.table("workspace.battery_silver.prices"), spark.table("workspace.battery_silver.grid"), START), "market_hours")
save(T.silver_weather(spark.table("workspace.battery_bronze.weather_raw").withColumnRenamed("value", "raw")), "weather_forecast")
save(T.silver_gas(spark.table("workspace.battery_bronze.gas_raw")), "gas_monthly")
print("Days with a forecast:", spark.table("workspace.battery_silver.weather_forecast").select("day").distinct().count())

# COMMAND ----------
# MAGIC %md
# MAGIC ## Quality check between silver and gold
# MAGIC A day reaches gold only if it has all 24 hours, every price is in range, and wind, solar and demand are present.

# COMMAND ----------
save(T.day_checks(spark.table("workspace.battery_silver.market_hours")), "day_checks")
checks = spark.table("workspace.battery_silver.day_checks")
display(checks.where("not passed").orderBy("day"))

# Keep one row per run, so the quality of the data can be followed over time.
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.battery_checks")
run = T.quality_run(checks)
run.write.mode("append").saveAsTable("workspace.battery_checks.quality_log")
display(spark.table("workspace.battery_checks.quality_log").orderBy("run_at", ascending=False))
good, total = checks.where("passed").count(), checks.count()
print(f"{good} of {total} days passed")
if total == 0 or good / total < 0.9:
    raise ValueError("Fewer than 90% of days passed, so gold was not updated.")
