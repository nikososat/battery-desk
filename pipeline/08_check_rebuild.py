# Databricks notebook source
# MAGIC %md
# MAGIC # 8. Check a clean rebuild
# MAGIC Compares your tables with the numbers the sample data should give (`sample_data/expected.json`).
# MAGIC Only for a workspace that holds the sample data and nothing newer.

# COMMAND ----------
import json, os
here = "/Workspace" + os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
expected = json.load(open(os.path.join(os.path.dirname(here), "sample_data", "expected.json")))
wrong = 0
for name, sql in expected["queries"].items():
    got, want = spark.sql(sql).first()[0], expected["values"][name]
    ok = got is not None and abs(float(got) - want) <= (0.01 if isinstance(want, float) else 0)
    wrong += not ok
    print(f"{'ok   ' if ok else 'WRONG'} {name}: {got}" + ("" if ok else f", expected {want}"))
if wrong:
    raise ValueError(f"{wrong} numbers differ from the sample.")
print("The rebuild matches the sample.")
