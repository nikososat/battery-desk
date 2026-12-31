# Databricks notebook source
# MAGIC %md
# MAGIC # 5. Governance: who can read what
# MAGIC Only the app can read gold, through its own identity (a service principal). It gets `SELECT` and nothing else.
# MAGIC Bronze, silver and the check tables stay with the owner. The broad grant to all account users is removed.

# COMMAND ----------
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

try:
    app_id = WorkspaceClient().api_client.do("GET", "/api/2.0/apps/battery-desk")["service_principal_client_id"]
    spark.sql(f"GRANT USE CATALOG ON CATALOG workspace TO `{app_id}`")
    spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA workspace.battery_gold TO `{app_id}`")
    print("The app can read gold.")
except NotFound:
    print("There is no app called battery-desk yet. Create it, then run this notebook again.")

spark.sql("REVOKE USE SCHEMA, SELECT ON SCHEMA workspace.battery_gold FROM `account users`")
display(spark.sql("SHOW GRANTS ON SCHEMA workspace.battery_gold"))
