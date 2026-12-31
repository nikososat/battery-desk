"""Runs the table logic on real files. Usage: python tests/test_pipeline.py <folder with the data files>"""
import glob, json, os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "pipeline"))
import transforms as T
from pyspark.sql import SparkSession, functions as F
data = sys.argv[1]
s = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 4).config("spark.sql.session.timeZone", "UTC")
     .config("spark.ui.enabled", "false").config("spark.driver.memory", "2g").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
def raw_prices(at): return s.read.csv(glob.glob(data + "/greece_*.csv"), header=True, schema=T.PRICE_SCHEMA).withColumn("source_file", F.lit(at)).withColumn("ingested_at", F.lit(at).cast("timestamp"))
# The same file uploaded twice, with one corrected price in the second upload.
b1 = raw_prices("2026-12-22 10:00:00"); b2 = raw_prices("2026-12-23 10:00:00").withColumn("price", F.when(F.col("ts_utc") == "2026-01-01 05:00:00", "77.77").otherwise(F.col("price")))
P = T.silver_prices(b1.unionByName(b2)).cache()
assert P.count() == b1.count(), "duplicates left after a repeated upload"
assert P.where("ts_utc = timestamp'2026-01-01 05:00:00'").first().price_eur_mwh == 77.77, "newest upload should win"
P = T.silver_prices(b1).cache()
g = s.read.text(glob.glob(data + "/grid_*.json"), wholetext=True).withColumnRenamed("value", "raw").withColumn("source_file", F.lit("f")).withColumn("ingested_at", F.current_timestamp())
G = T.silver_grid(g).cache(); assert G.count() == G.select("ts_utc").distinct().count()
H = T.market_hours(P, G, "2026-01-01").cache(); C = T.day_checks(H).cache()
C.where("not passed").select("day", "reason").orderBy("day").show(20, False)
M = T.gold_market(H, C).cache(); D = T.gold_battery_days(M).cache(); R = T.gold_risk(D).cache()
R.show(truncate=False); D.orderBy(F.desc("best_profit_eur")).show(3)
print("days", D.count(), "hours", M.count())
assert M.count() == 24 * D.count()
assert D.where("habit_profit_eur > best_profit_eur + 1").count() == 0, "habit can't beat the best plan"
bad = H.withColumn("price_eur_mwh", F.when((F.col("day") == "2026-02-02") & (F.col("hour") == 3), 99999.0).otherwise(F.col("price_eur_mwh")))
assert T.day_checks(bad).where("day = '2026-02-02'").first().passed is False, "out-of-range price should fail the day"
D.toPandas().to_json(os.path.join(tempfile.gettempdir(), "days_out.json"), orient="records", date_format="iso")
# Weather: raw replies with the 48-hour forecast, one file read twice, and one place missing for one hour.
W = s.read.text(glob.glob(data + "/weather_*.json"), wholetext=True).withColumnRenamed("value", "raw").withColumn("source_file", F.lit("a")).withColumn("ingested_at", F.lit("2026-12-22").cast("timestamp"))
w1, w2 = T.silver_weather(W).cache(), T.silver_weather(W.unionByName(W.withColumn("source_file", F.lit("b"))))
assert w1.count() == w2.count() > 0 and w1.count() == w1.select("day", "hour").distinct().count(), "duplicate weather hours"
first = w1.where("day = '2026-01-01' and hour = 0").first()
raw = json.load(open(sorted(glob.glob(data + "/weather_*.json"))[0]))
assert abs(first.temp_c - sum(p["hourly"]["temperature_2m_previous_day2"][0] for p in raw) / 8) < 1e-6, "average over places is wrong"
raw[3]["hourly"]["cloud_cover_previous_day2"][5] = None
hole = T.silver_weather(s.createDataFrame([(json.dumps(raw), "a")], "raw string, source_file string").withColumn("ingested_at", F.current_timestamp())).cache()
assert hole.where("day = '2026-01-01' and hour = 5").count() == 0 and T.gold_weather(hole).where("day = '2026-01-01'").count() == 0, "a day with a hole must not reach gold"
gas = s.createDataFrame([("2026-01", "11.76", "a"), ("2026-01", "12", "b"), ("oops", "1", "a"), ("2026-02", "n/a", "a")], "month string, gas_usd_mmbtu string, source_file string").withColumn("ingested_at", F.lit("2026-12-22").cast("timestamp"))
assert [tuple(r) for r in T.silver_gas(gas).collect()] == [("2026-01", 12.0)]
for t in (w1, T.silver_gas(gas)): T.describe(t)
print("weather days", T.gold_weather(w1).select("day").distinct().count())
print("ALL CHECKS PASSED")
