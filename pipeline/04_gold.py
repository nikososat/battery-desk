# Databricks notebook source
# MAGIC %md
# MAGIC # 4. Gold: tables the app and Genie read
# MAGIC 1. Build every table in `battery_staging`, which the app and Genie can't see.
# MAGIC 2. Check that the tables belong together. If they don't, the run stops here and gold is untouched.
# MAGIC 3. Switch all the gold tables in one transaction, so readers never find tables from two different runs.

# COMMAND ----------
import os, sys
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, "/Workspace" + os.path.dirname(here))
import release as R, transforms as T

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {R.STAGING}")
COMMENTS = {}

def save(df, name, comment):
    T.describe(df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{R.STAGING}.{name}")
    COMMENTS[name] = comment

save(T.gold_market(spark.table("workspace.battery_silver.market_hours"), spark.table("workspace.battery_silver.day_checks")),
     "market_hours", "Greek electricity by local hour: price in EUR per MWh, wind, solar and demand in MW. Only days that passed the quality check.")
save(T.gold_battery_days(spark.table("workspace.battery_staging.market_hours")),
     "battery_days", "Simulated daily profit in EUR of a 330 MW, 790 MWh battery. habit = charge 11:00-13:59 and sell 19:00-21:59. best = perfect hindsight.")
save(T.gold_risk(spark.table("workspace.battery_staging.battery_days")),
     "risk_summary", "Risk of the habit plan. bad_day_profit_eur is the 5th percentile: about 1 day in 20 is worse. Scenarios use the 10 percent most extreme days.")
save(T.gold_weather(spark.table("workspace.battery_silver.weather_forecast")),
     "weather_forecast", "Weather forecast for Greece by local hour, averaged over eight places. Made 48 hours before each hour. Source: Open-Meteo.")
save(spark.table("workspace.battery_silver.gas_monthly"),
     "gas_monthly", "Average European natural gas price by month. Source: World Bank Commodity Price Data.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Coverage and freshness
# MAGIC The quality check says whether each day is right. These two tables say which dates gold covers and how recent each source is.

# COMMAND ----------
import datetime as dt, zoneinfo
silver = lambda t: spark.table(f"workspace.battery_silver.{t}")
spark.conf.set("spark.sql.session.timeZone", "UTC")  # silver was written in UTC
today = dt.datetime.now(zoneinfo.ZoneInfo(T.TZ)).date().isoformat()
save(T.coverage(silver("day_checks")), "data_coverage", "Which dates gold covers, and how many days failed the quality check.")
save(T.source_freshness(silver("prices"), silver("grid"), silver("weather_forecast"), silver("gas_monthly"), today),
     "source_freshness", "The newest complete day of each source, and whether it is stale.")

# The release ID switches together with the tables, so the app can tell whether everything it read belongs to one run.
release_id = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d-%H%M%S")
save(spark.createDataFrame([(release_id,)], "release_id string"), "release_info", "Which pipeline run published the gold tables.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Check, then switch

# COMMAND ----------
found = R.problems({name: spark.table(f"{R.STAGING}.{name}") for name in COMMENTS})
if found:
    raise ValueError("Gold is untouched, because the staged tables don't fit together: " + "; ".join(found))
print(f"CHECKS PASSED: {len(COMMENTS)} staged tables fit together")
for name, comment in COMMENTS.items():
    R.prepare(spark, name, comment)
spark.sql(R.switch_sql(COMMENTS))
print(f"GOLD SWITCHED: {len(COMMENTS)} tables in one transaction, release {release_id}")

# COMMAND ----------
for r in spark.table("workspace.battery_gold.source_freshness").collect():
    print(f"{'STALE' if r.is_stale else 'fresh'}  {r.source}: newest complete day {r.newest_complete_day}, {r.days_behind} days behind")
display(spark.table("workspace.battery_gold.data_coverage"))
display(spark.table("workspace.battery_gold.risk_summary"))
