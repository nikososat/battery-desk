# Databricks notebook source
# MAGIC %md
# MAGIC # 1b. Ingestion: fetch past weather forecasts
# MAGIC Asks Open-Meteo for the forecast that was made 48 hours before each hour, for eight places in Greece. The first run
# MAGIC collects every month of 2026. Later runs only collect months that are missing or not finished.
# MAGIC Free for non-commercial use, CC BY 4.0. If the site refuses, this step fails, so the job shows it.

# COMMAND ----------
import datetime as dt, os, time, requests
base = "/Volumes/workspace/battery_bronze/landing/weather"
# Athens, Thessaloniki, Alexandroupoli, Larissa, Kozani, Karystos, Tripoli, Heraklion
PLACES = [(37.98, 23.73), (40.64, 22.94), (40.85, 25.87), (39.64, 22.42), (40.30, 21.79), (38.02, 24.42), (37.51, 22.37), (35.34, 25.14)]
FIELDS = ["temperature_2m", "wind_speed_10m", "shortwave_radiation", "cloud_cover"]
now = dt.datetime.now(dt.timezone.utc)
os.makedirs(base, exist_ok=True)
done = {f.split("_")[1] for f in os.listdir(base) if f.endswith("_full.json")}

first = dt.date(2026, 1, 1)
while first <= now.date():
    following = (first.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    last, name = min(following - dt.timedelta(days=1), now.date()), f"{first:%Y-%m}"
    if name not in done:
        r = requests.get("https://previous-runs-api.open-meteo.com/v1/forecast", timeout=90, params={
            "latitude": ",".join(str(a) for a, _ in PLACES), "longitude": ",".join(str(b) for _, b in PLACES),
            "start_date": str(first), "end_date": str(last), "timezone": "Europe/Athens",
            "hourly": ",".join(f + "_previous_day2" for f in FIELDS)})
        if r.status_code != 200:
            raise RuntimeError(f"Open-Meteo refused {name}: {r.status_code} {r.text[:200]}")
        if len(r.json()) != len(PLACES):
            raise ValueError(f"Expected {len(PLACES)} places for {name}.")
        finished = now.date() > following
        with open(f"{base}/weather_{name}_{'full' if finished else now.strftime('%Y%m%dT%H%M%S')}.json", "w") as f:
            f.write(r.text)
        print("Saved", name)
        time.sleep(5)  # stay well inside the free limit
    first = following
print("Forecasts are up to date.")
