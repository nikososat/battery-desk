# Databricks notebook source
# MAGIC %md
# MAGIC # 9. Rebuild test: the whole pipeline from the sample data, beside your own tables
# MAGIC Runs the code of notebooks `00_setup`, `00b`, `02`, `03` and `04` from this folder, unchanged except for one thing: the schemas are called
# MAGIC `rebuild_bronze`, `rebuild_silver` and so on, so your `battery_` tables aren't touched. Then it compares the result with
# MAGIC `sample_data/expected.json`, and breaks a switch on purpose to check that gold stays complete.
# MAGIC Each run starts by deleting the `rebuild_` schemas of the last one. It takes about 5 minutes.

# COMMAND ----------
import base64, json, os, re, sys
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ExportFormat

folder = os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
sys.path.insert(0, "/Workspace" + folder)
import release as R
LAYERS = ("bronze", "silver", "staging", "gold", "checks")
renamed = lambda text: re.sub(r"battery_(bronze|silver|staging|gold|checks)\b", r"rebuild_\1", text)
R.STAGING, R.GOLD = renamed(R.STAGING), renamed(R.GOLD)
for layer in LAYERS:
    spark.sql(f"DROP SCHEMA IF EXISTS workspace.rebuild_{layer} CASCADE")

w = WorkspaceClient()
def run(notebook):
    print(f"\n--- {notebook}")
    code = base64.b64decode(w.workspace.export(f"{folder}/{notebook}", format=ExportFormat.SOURCE).content).decode()
    if notebook == "00_setup":
        code = code.split("import requests")[0]  # the rebuild doesn't need the internet
    exec(compile(renamed(code), notebook, "exec"), {"spark": spark, "dbutils": dbutils, "display": display})

for notebook in ("00_setup", "00b_load_sample", "02_bronze", "03_silver", "04_gold"):
    run(notebook)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Compare with the expected numbers

# COMMAND ----------
expected, wrong = json.load(open(f"/Workspace{os.path.dirname(folder)}/sample_data/expected.json")), 0
for name, sql in expected["queries"].items():
    got, want = spark.sql(renamed(sql)).first()[0], expected["values"][name]
    ok = got is not None and abs(float(got) - want) <= (0.01 if isinstance(want, float) else 0)
    wrong += not ok
    print(f"{'ok   ' if ok else 'WRONG'} {name}: {got}" + ("" if ok else f", expected {want}"))
if wrong:
    raise ValueError(f"{wrong} numbers differ from the sample.")
print(f"REBUILD MATCHES: {len(expected['values'])} of {len(expected['values'])} numbers")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Break a switch on purpose
# MAGIC This transaction empties two gold tables and then fails. Databricks should undo it, so the row counts must stay the same.

# COMMAND ----------
def rows():
    return {t: spark.sql(f"SELECT count(*) FROM {R.GOLD}.{t}").first()[0] for t in ("market_hours", "battery_days", "gas_monthly")}

before = rows()
try:
    spark.sql(f"""BEGIN ATOMIC
  DELETE FROM {R.GOLD}.market_hours;
  DELETE FROM {R.GOLD}.battery_days;
  INSERT INTO {R.GOLD}.gas_monthly SELECT month, CAST(raise_error('broken on purpose') AS DOUBLE) FROM {R.STAGING}.gas_monthly;
END;""")
except Exception as e:
    if "broken on purpose" not in str(e):
        raise
else:
    raise ValueError("The broken switch should have failed.")
after = rows()
print("before:", before)
print("after: ", after)
if after != before:
    raise ValueError("The broken switch changed gold.")
print("BROKEN SWITCH UNDONE: gold is unchanged")
