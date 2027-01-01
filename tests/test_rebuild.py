"""Rebuilds every table from sample_data and compares it with expected.json. Usage: python tests/test_rebuild.py [--write]"""
import datetime as dt, glob, json, os, sys
root = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."); sys.path.insert(0, root + "/pipeline")
import genie_checks as C, transforms as T
from pyspark.sql import SparkSession, functions as F
s = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 4).config("spark.sql.session.timeZone", "UTC")
     .config("spark.ui.enabled", "false").config("spark.driver.memory", "2g").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
stamp = lambda d: d.withColumn("source_file", F.lit("f")).withColumn("ingested_at", F.lit("2026-12-31").cast("timestamp"))
text = lambda k: stamp(s.read.text(glob.glob(f"{root}/sample_data/{k}_*.json"), wholetext=True))
t = {"prices_raw": stamp(s.read.csv(glob.glob(root + "/sample_data/greece_*.csv"), header=True, schema=T.PRICE_SCHEMA)), "grid_raw": text("grid"), "weather_raw": text("weather"),
     "gas_raw": stamp(s.read.csv(root + "/pipeline/gas_monthly.csv", header=True, schema="month string, gas_usd_mmbtu string"))}
t["prices"] = T.silver_prices(t["prices_raw"]).cache(); t["grid"] = T.silver_grid(t["grid_raw"].withColumnRenamed("value", "raw")).cache()
t["silver_weather"] = T.silver_weather(t["weather_raw"].withColumnRenamed("value", "raw")).cache(); t["gas_monthly"] = T.silver_gas(t["gas_raw"]).cache()
H = T.market_hours(t["prices"], t["grid"], "2026-01-01").cache(); t["day_checks"] = T.day_checks(H).cache()
t["market_hours"] = T.gold_market(H, t["day_checks"]).cache(); t["battery_days"] = T.gold_battery_days(t["market_hours"]).cache()
t["risk_summary"] = T.gold_risk(t["battery_days"]).cache(); t["gold_weather"] = T.gold_weather(t["silver_weather"]).cache(); t["data_coverage"] = T.coverage(t["day_checks"]).cache()
for k, d in t.items(): d.createOrReplaceTempView(k)
B, S, G = "workspace.battery_bronze.", "workspace.battery_silver.", "workspace.battery_gold."
Q = {"bronze price rows": f"SELECT count(*) FROM {B}prices_raw", "bronze grid files": f"SELECT count(*) FROM {B}grid_raw", "bronze weather files": f"SELECT count(*) FROM {B}weather_raw",
     "silver price hours": f"SELECT count(*) FROM {S}prices", "silver grid hours": f"SELECT count(*) FROM {S}grid", "silver weather hours": f"SELECT count(*) FROM {S}weather_forecast",
     "calendar days checked": f"SELECT count(*) FROM {S}day_checks", "days passed": f"SELECT count(*) FROM {S}day_checks WHERE passed",
     "gold hours": f"SELECT count(*) FROM {G}market_hours", "gold days": f"SELECT count(*) FROM {G}battery_days", "gold weather days": f"SELECT count(DISTINCT day) FROM {G}weather_forecast",
     "average habit profit per day": f"SELECT avg(habit_profit_eur) FROM {G}battery_days", "average best profit per day": f"SELECT avg(best_profit_eur) FROM {G}battery_days",
     "losing days": f"SELECT losing_days FROM {G}risk_summary WHERE scenario = 'all'"}
def local(q):
    return s.sql(q.replace(S + "weather_forecast", "silver_weather").replace(G + "weather_forecast", "gold_weather").replace(B, "").replace(S, "").replace(G, "")).first()
got = {k: local(q)[0] for k, q in Q.items()}
path = root + "/sample_data/expected.json"
if "--write" in sys.argv: json.dump({"snapshot": "1 January to 22 December 2026", "queries": Q, "values": got}, open(path, "w"), indent=1)
want = json.load(open(path)); assert want["queries"] == Q
for k, v in got.items():
    print(f"{k}: {v}"); assert abs(v - want["values"][k]) <= (0.01 if isinstance(v, float) else 0), k
t["day_checks"].where("not passed").select("day", "n", "reason").orderBy("day").show(30, False)
t["data_coverage"].show()
# A date with no rows at all must be counted and left out.
gap = T.day_checks(H.where("day <> '2026-03-10'")).where("day = '2026-03-10'").first(); assert gap and not gap.passed and gap.n == 0
# Freshness: the same data is fresh on 23 December and stale on 31 December, although the quality check passes both times.
def fresh(today): return {r.source: r for r in T.source_freshness(t["prices"], t["grid"], t["silver_weather"], t["gas_monthly"], today).collect()}
a, b = fresh("2026-12-23"), fresh("2026-12-31"); print(*b.values(), sep="\n")
assert not a["prices"].is_stale and b["prices"].is_stale and b["wind, solar and demand"].is_stale and b["prices"].newest_complete_day == dt.date(2026, 12, 22)
empty = T.source_freshness(t["prices"].limit(0), t["grid"], t["silver_weather"], t["gas_monthly"], "2026-12-23").where("source = 'prices'").first(); assert empty.is_stale
T.describe(t["data_coverage"]); T.describe(T.source_freshness(t["prices"], t["grid"], t["silver_weather"], t["gas_monthly"], "2026-12-23"))
# The best-month question: the value, the column it is in, then the words around it.
_, sql, rules = C.QUESTIONS[-1]; truth = list(local(sql)); months = local(C.MONTHS_SQL)[0]; print(truth, months)
names = ["month", "total_habit_profit_eur"]
assert C.QUESTIONS[-1][0] == C.BEST_MONTH and all(C.mark(truth, rules, names, [[m, str(truth[1])]]) == "right" for m in ("2026-10", "2026-10-01T00:00:00.000Z", "October 2026", "10", "Oct"))
assert C.mark(truth, rules, names, [["2026-09", str(truth[1])]]) == "wrong" and C.mark(truth, rules, names, [["2026-10", "152000"]]) == "wrong"
seen = "The **most profitable month** was October 2026, with a **total profit of 4,561,228.22 EUR**. Only one month is shown in the data, so October 2026 had the highest profit among the months available."
assert len(C.explained(seen, months, truth[1])) == 3, C.explained(seen, months, truth[1])
assert C.explained("With the habit plan, October had the highest total profit among all twelve months.", months, truth[1]) == []
print("REBUILD CHECKS PASSED")
