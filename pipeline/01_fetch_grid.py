# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Ingestion: fetch wind, solar and demand
# MAGIC Saves the last 14 days from Energy-Charts as a raw file. If the site doesn't answer, this step fails, so the job
# MAGIC tries again and then sends an email. Gold keeps its last good version. Overlapping days are fine: silver keeps the newest value.
# MAGIC
# MAGIC To fill in history, type a first day such as `2026-01-01` in the `start` box at the top, then run. It asks for 90 days at a time.

# COMMAND ----------
import datetime as dt, requests
base = "/Volumes/workspace/battery_bronze/landing/grid"
now = dt.datetime.now(dt.timezone.utc)
dbutils.widgets.text("start", "")
typed = dbutils.widgets.get("start").strip()
first = dt.date.fromisoformat(typed) if typed else now.date() - dt.timedelta(days=14)
if first > now.date():
    raise ValueError("The start day is in the future.")
newest = []
while first <= now.date():
    last = min(first + dt.timedelta(days=89), now.date())
    r = requests.get("https://api.energy-charts.info/public_power",
                     params={"country": "gr", "start": str(first), "end": str(last)}, timeout=60)
    r.raise_for_status()
    series = {s["name"]: s["data"] for s in r.json()["production_types"]}
    for name in ("Wind onshore", "Solar", "Load"):
        # A short last piece may hold only today, before any value is published.
        if (last - first).days >= 3 and not any(v is not None for v in series.get(name, [])):
            raise ValueError(f"Energy-Charts sent no values for {name}.")
    path = f"{base}/grid_{first:%Y%m%d}_{last:%Y%m%d}_{now:%Y%m%dT%H%M%S}.json"
    with open(path, "w") as f:
        f.write(r.text)
    print("Saved", path)
    newest += [t for t, v in zip(r.json()["unix_seconds"], series.get("Load", [])) if v is not None]
    first = last + dt.timedelta(days=1)
if newest:
    print("Newest hour with demand:", dt.datetime.fromtimestamp(max(newest), dt.timezone.utc), "UTC")
