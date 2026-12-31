# Databricks notebook source
# MAGIC %md
# MAGIC # 0b. Load the sample data (optional, for a clean rebuild)
# MAGIC Copies the fixed snapshot in `sample_data` to the landing folders: Greek prices, demand, wind, solar and weather forecasts
# MAGIC for 1 January to 22 December 2026. Use it in an empty workspace, then run `02` to `04` and `08_check_rebuild`.
# MAGIC Don't run it on top of newer data, because silver keeps the file that was loaded last.

# COMMAND ----------
import os, shutil
here = "/Workspace" + os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
source, base = os.path.join(os.path.dirname(here), "sample_data"), "/Volumes/workspace/battery_bronze/landing"
if spark.catalog.tableExists("workspace.battery_bronze.prices_raw"):
    raise ValueError("Bronze already has data, so nothing was copied. The sample is for an empty workspace.")
names = sorted(n for n in os.listdir(source) if n.startswith(("greece_", "grid_", "weather_")))
if len(names) != 15:
    raise ValueError(f"Expected 15 sample files in {source}, found {len(names)}.")
for name in names:
    folder = {"greece": "prices", "grid": "grid", "weather": "weather"}[name.split("_")[0]]
    shutil.copyfile(f"{source}/{name}", f"{base}/{folder}/{name}")
    print("Copied", name, "to", folder)
