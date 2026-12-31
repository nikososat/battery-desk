# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Ingestion: fetch wind, solar and demand
# MAGIC Saves the last 14 days from Energy-Charts as a raw file. If the site doesn't answer, this step fails, so the job
# MAGIC tries again and then sends an email. Gold keeps its last good version. Overlapping days are fine: silver keeps the newest value.

# COMMAND ----------
import datetime as dt, requests
base = "/Volumes/workspace/battery_bronze/landing/grid"
now = dt.datetime.now(dt.timezone.utc)
r = requests.get("https://api.energy-charts.info/public_power",
                 params={"country": "gr", "start": str(now.date() - dt.timedelta(days=14)), "end": str(now.date())}, timeout=60)
r.raise_for_status()
series = {s["name"]: s["data"] for s in r.json()["production_types"]}
for name in ("Wind onshore", "Solar", "Load"):
    if not any(v is not None for v in series.get(name, [])):
        raise ValueError(f"Energy-Charts sent no values for {name}.")
path = f"{base}/grid_{now:%Y%m%dT%H%M%S}.json"
with open(path, "w") as f:
    f.write(r.text)
hours = [t for t, v in zip(r.json()["unix_seconds"], series["Load"]) if v is not None]
print("Saved", path)
print("Newest hour with demand:", dt.datetime.fromtimestamp(max(hours), dt.timezone.utc), "UTC")
