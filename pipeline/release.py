"""Publishing gold as one release: every table is built and checked in staging first, then all of them switch together."""
from pyspark.sql import DataFrame, functions as F

STAGING, GOLD = "workspace.battery_staging", "workspace.battery_gold"
# One transaction over several tables needs this Delta feature (catalog commits) on each table it writes to.
FEATURE = "delta.feature.catalogManaged"


def problems(t: dict) -> list:
    """Do the staged tables belong together? Returns what is wrong. An empty list means they are safe to publish."""
    out = [f"{name} is empty" for name, df in t.items() if df.isEmpty()]
    if out:
        return out
    hours = t["market_hours"].groupBy("day").agg(F.countDistinct("hour").alias("n"), F.count("*").alias("rows"))
    if not hours.where("n != 24 or rows != 24").isEmpty():
        out.append("market_hours has a day without exactly 24 hours")
    days, battery = hours.select("day"), t["battery_days"].select("day")
    if battery.count() != battery.distinct().count():
        out.append("battery_days repeats a day")
    if not days.exceptAll(battery.distinct()).isEmpty() or not battery.distinct().exceptAll(days).isEmpty():
        out.append("market_hours and battery_days cover different days")
    n, average = t["battery_days"].agg(F.count("*"), F.avg("habit_profit_eur")).first()
    risk = t["risk_summary"].where("scenario = 'all'").first()
    if risk is None or risk.days != n or abs(risk.avg_profit_eur - average) > 0.01:
        out.append("risk_summary does not match battery_days")
    if t["data_coverage"].first().days_published != n:
        out.append("data_coverage does not match battery_days")
    if t["source_freshness"].count() != 4:
        out.append("source_freshness should have four sources")
    if t["release_info"].count() != 1:
        out.append("release_info should have one row")
    return out


def switch_sql(names) -> str:
    """One transaction that replaces the rows of every gold table. If any statement fails, Databricks undoes them all."""
    lines = [f"  DELETE FROM {GOLD}.{n};\n  INSERT INTO {GOLD}.{n} BY NAME SELECT * FROM {STAGING}.{n};" for n in names]
    return "BEGIN ATOMIC\n" + "\n".join(lines) + "\nEND;"


def prepare(spark, name: str, comment: str):
    """Before the switch: make sure the gold table exists, has the expected columns and can join a transaction."""
    staged, table = spark.table(f"{STAGING}.{name}"), f"{GOLD}.{name}"
    if not spark.catalog.tableExists(table):
        staged.limit(0).write.saveAsTable(table)
    shape = lambda df: sorted((f.name, f.dataType.simpleString()) for f in df.schema)
    if shape(spark.table(table)) != shape(staged):
        raise ValueError(f"The columns of {table} have changed. Gold is untouched. Drop that table, then run this notebook again.")
    if FEATURE not in {r.key for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}:
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{FEATURE}' = 'supported')")
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")
