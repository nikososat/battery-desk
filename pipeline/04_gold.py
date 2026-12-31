# Databricks notebook source
# MAGIC %md
# MAGIC # 4. Gold: tables the app and Genie read

# COMMAND ----------
import os, sys
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, "/Workspace" + os.path.dirname(here))
import transforms as T

def save(df, name, comment):
    t = f"workspace.battery_gold.{name}"
    T.describe(df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t)
    spark.sql(f"COMMENT ON TABLE {t} IS '{comment}'")

save(T.gold_market(spark.table("workspace.battery_silver.market_hours"), spark.table("workspace.battery_silver.day_checks")),
     "market_hours", "Greek electricity by local hour: price in EUR per MWh, wind, solar and demand in MW. Only days that passed the quality check.")
save(T.gold_battery_days(spark.table("workspace.battery_gold.market_hours")),
     "battery_days", "Simulated daily profit in EUR of a 330 MW, 790 MWh battery. habit = charge 11:00-13:59 and sell 19:00-21:59. best = perfect hindsight.")
save(T.gold_risk(spark.table("workspace.battery_gold.battery_days")),
     "risk_summary", "Risk of the habit plan. bad_day_profit_eur is the 5th percentile: about 1 day in 20 is worse. Scenarios use the 10 percent most extreme days.")
save(T.gold_weather(spark.table("workspace.battery_silver.weather_forecast")),
     "weather_forecast", "Weather forecast for Greece by local hour, averaged over eight places. Made 48 hours before each hour. Source: Open-Meteo.")
save(spark.table("workspace.battery_silver.gas_monthly"),
     "gas_monthly", "Average European natural gas price by month. Source: World Bank Commodity Price Data.")
display(spark.table("workspace.battery_gold.risk_summary"))
