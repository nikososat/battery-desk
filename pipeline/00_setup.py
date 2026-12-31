# Databricks notebook source
# MAGIC %md
# MAGIC # 0. Setup (run once)
# MAGIC Creates the schemas and the landing folder, then checks whether this workspace can reach Energy-Charts.

# COMMAND ----------
CATALOG = "workspace"
for s in ("battery_bronze", "battery_silver", "battery_gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{s}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.battery_bronze.landing")
base = f"/Volumes/{CATALOG}/battery_bronze/landing"
for d in ("prices", "grid", "weather", "gas", "_state"):
    dbutils.fs.mkdirs(f"{base}/{d}")
print("Upload price files to:", f"{base}/prices")
print("Upload grid files to: ", f"{base}/grid")

# Monthly gas prices come with this project. Replace the file here when the World Bank publishes a new month.
import os, shutil
here = "/Workspace" + os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
shutil.copyfile(f"{here}/gas_monthly.csv", f"{base}/gas/gas_monthly_v1.csv")
print("Gas prices copied to:  ", f"{base}/gas")

# COMMAND ----------
import requests
try:
    r = requests.get("https://api.energy-charts.info/public_power", params={"country": "gr"}, timeout=30)
    print("Energy-Charts reachable, status", r.status_code)
except Exception as e:
    print("Energy-Charts NOT reachable from here. Upload the grid files by hand instead.\n", type(e).__name__)
