"""Tries to publish gold tables that don't belong together, and checks the one-transaction switch. Usage: python tests/test_release.py"""
import datetime as dt, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "pipeline"))
import release as R
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2).config("spark.ui.enabled", "false").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
D = [dt.date(2026, 1, d) for d in (1, 2, 3)]
hours = lambda days, n=24: s.createDataFrame([(d, h) for d in days for h in range(n)], "day date, hour int")
battery = lambda days: s.createDataFrame([(d, 10.0 * d.day) for d in days], "day date, habit_profit_eur double")
risk = lambda n, avg: s.createDataFrame([("all", n, avg)], "scenario string, days long, avg_profit_eur double")
cover = lambda n: s.createDataFrame([(n,)], "days_published long")
fresh = lambda n: s.createDataFrame([(str(i),) for i in range(n)], "source string")
good = {"market_hours": hours(D), "battery_days": battery(D), "risk_summary": risk(3, 20.0), "weather_forecast": hours(D), "gas_monthly": fresh(1),
        "data_coverage": cover(3), "source_freshness": fresh(4), "release_info": fresh(1)}
assert R.problems(good) == []
bad = {"market_hours is empty": {"market_hours": hours([D[0]]).limit(0)},
       "market_hours has a day without exactly 24 hours": {"market_hours": hours(D, 23)},
       "battery_days repeats a day": {"battery_days": battery(D + D[:1])},
       "market_hours and battery_days cover different days": {"battery_days": battery(D[:2])},  # tables from two runs
       "risk_summary does not match battery_days": {"risk_summary": risk(3, 21.0)},
       "data_coverage does not match battery_days": {"data_coverage": cover(2)},
       "source_freshness should have four sources": {"source_freshness": fresh(3)},
       "release_info should have one row": {"release_info": fresh(2)}}
for problem, change in bad.items():
    assert problem in R.problems({**good, **change}), problem
    print("caught:", problem)
sql = R.switch_sql(good)
assert sql.startswith("BEGIN ATOMIC\n") and sql.endswith("\nEND;") and sql.count("BEGIN") == 1
assert all(sql.count(f"DELETE FROM {R.GOLD}.{n};") == 1 and sql.count(f"INSERT INTO {R.GOLD}.{n} BY NAME SELECT * FROM {R.STAGING}.{n};") == 1 for n in good)
print("RELEASE CHECKS PASSED")
