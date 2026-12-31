"""Runs the Genie answer SQL on test tables and tries the marker. Usage: python tests/test_genie_checks.py <data folder>"""
import datetime as dt, glob, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "pipeline"))
import genie_checks as C, transforms as T
from pyspark.sql import SparkSession, functions as F
s = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 4).config("spark.sql.session.timeZone", "UTC")
     .config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", "/tmp/bd-warehouse").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
add = lambda d: d.withColumn("source_file", F.lit("f")).withColumn("ingested_at", F.current_timestamp())
P = T.silver_prices(add(s.read.csv(glob.glob(sys.argv[1] + "/greece_*.csv"), header=True, schema=T.PRICE_SCHEMA)))
G = T.silver_grid(add(s.read.text(glob.glob(sys.argv[1] + "/grid_*.json"), wholetext=True).withColumnRenamed("value", "raw")))
H = T.market_hours(P, G, "2026-01-01").cache(); K = T.day_checks(H).cache(); M = T.gold_market(H, K).cache()
q = T.quality_run(K).first(); print(q)
assert q.days == q.passed + q.wrong_hours + q.bad_price + q.no_grid_data and q.gate_open
D = T.gold_battery_days(M).cache()
for name, df in {"market_hours": M, "battery_days": D, "risk_summary": T.gold_risk(D)}.items():
    T.describe(df).write.mode("overwrite").option("path", f"/tmp/bd-warehouse/{name}").saveAsTable(name)
    assert all(r.comment for r in s.sql(f"DESCRIBE {name}").collect()), "every gold column needs a comment"
assert len(C.QUESTIONS) == 21
for question, sql in C.QUESTIONS:
    want = list(s.sql(sql.replace(C.G + ".", "")).first())
    assert all(w is not None for w in want), question
    assert C.mark(want, [[str(w) for w in want]]), "the right answer must pass"
    assert C.mark(want, [["x"] + [str(round(w, 2)) if isinstance(w, float) else str(w) for w in want]]), "rounding must pass"
    assert not C.mark(want, [[str(w * 1.01 + 1) if isinstance(w, (int, float)) else "2020-01" + "-01" * isinstance(w, dt.date) for w in want]]), "a wrong answer must fail"
    print(f"{question:85} {want}")
assert not C.mark([5], []) and not C.mark([5], [[None]]) and not C.mark([349], [["350"]])
print("GENIE CHECKS PASSED")
