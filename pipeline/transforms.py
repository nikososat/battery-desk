"""Battery Desk: the table logic, kept free of Databricks-only calls so it can be tested anywhere."""
from pyspark.sql import DataFrame, Window, functions as F

TZ = "Europe/Athens"
PRICE_SCHEMA = "country string, iso3 string, ts_utc string, ts_local string, price string"
GRID_JSON = "struct<unix_seconds:array<bigint>,production_types:array<struct<name:string,data:array<double>>>>"
GRID_SERIES = {"Wind onshore": "wind_mw", "Solar": "solar_mw", "Load": "load_mw"}
# Weather comes as the forecast made 48 hours before each hour, so it never knows more than a trader does when bids close.
WEATHER = {"temperature_2m": "temp_c", "wind_speed_10m": "wind_kmh", "shortwave_radiation": "sun_wm2", "cloud_cover": "cloud_pct"}
LEAD = "_previous_day2"
PLACES = 8
WEATHER_JSON = ("array<struct<latitude:double,longitude:double,hourly:struct<time:array<string>,"
                + ",".join(f"{v}{LEAD}:array<double>" for v in WEATHER) + ">>>")
# European day-ahead prices have legal limits; anything outside this range is a data error.
PRICE_MIN, PRICE_MAX = -500.0, 5000.0
COLUMN_COMMENTS = {
    "ts_utc": "Start of the hour in UTC", "day": "Date in Greek local time", "hour": "Hour of the day in Greek local time, 0 to 23",
    "price_eur_mwh": "Day-ahead electricity price for the hour, EUR per MWh. Can be zero or negative",
    "wind_mw": "Average wind generation in the hour, MW", "solar_mw": "Average solar generation in the hour, MW",
    "load_mw": "Electricity demand in the hour, MW",
    "habit_profit_eur": "Profit of the habit plan that day, EUR: charge 11:00-13:59, sell 19:00-21:59. Negative means a loss",
    "best_profit_eur": "Highest profit possible that day with perfect hindsight, EUR",
    "price_min": "Lowest hourly price of the day, EUR per MWh", "price_max": "Highest hourly price of the day, EUR per MWh",
    "price_avg": "Average hourly price of the day, EUR per MWh",
    "wind_avg_mw": "Average wind generation over the day, MW", "solar_avg_mw": "Average solar generation over the day, MW",
    "scenario": "Which days are included: all, or the 10 percent that were calmest, windiest or least_sunny",
    "days": "Number of days in the scenario", "avg_profit_eur": "Average daily profit of the habit plan, EUR",
    "bad_day_profit_eur": "Bad day profit, EUR: about 1 day in 20 is worse (5th percentile)",
    "avg_of_worst_days_eur": "Average profit on the worst 5 percent of days, EUR",
    "temp_c": "Forecast temperature, degrees Celsius", "wind_kmh": "Forecast wind speed at 10 m, km per hour",
    "sun_wm2": "Forecast sunlight reaching the ground, W per square metre", "cloud_pct": "Forecast cloud cover, percent",
    "month": "Month, as yyyy-MM", "gas_usd_mmbtu": "Average natural gas price in Europe for the month, US dollars per MMBtu",
    "source": "Where the data comes from", "newest_complete_day": "Newest day with all 24 hours from this source. For gas, the end of the newest month",
    "days_behind": "Days between the newest complete day and the day of the check", "stale_after_days": "Days behind at which this source counts as stale",
    "is_stale": "True if the source is further behind than allowed", "checked_on": "Date of the check, Greek time",
    "first_day": "First day in gold", "last_day": "Last day in gold", "days_checked": "Calendar days checked, including days without any data",
    "days_published": "Days that passed the quality check and are in gold", "days_excluded": "Days that failed the check and are not in gold",
    "release_id": "ID of the pipeline run that published these gold tables, from its time in UTC",
    "losing_days": "Number of days when the habit plan lost money",
}


def silver_prices(bronze: DataFrame) -> DataFrame:
    """Typed prices, one row per hour. Every upload repeats the full history, so the newest file wins."""
    newest = Window.partitionBy("ts_utc").orderBy(F.col("ingested_at").desc(), F.col("source_file").desc())
    return (
        bronze.where(F.col("iso3") == "GRC")
        .select(
            F.to_timestamp("ts_utc", "yyyy-MM-dd HH:mm:ss").alias("ts_utc"),
            F.to_timestamp("ts_local", "yyyy-MM-dd HH:mm:ss").alias("ts_local"),
            F.expr("try_cast(price as double)").alias("price_eur_mwh"),
            "source_file", "ingested_at",
        )
        .where("ts_utc is not null")
        .withColumn("rn", F.row_number().over(newest)).where("rn = 1").drop("rn")
    )


def silver_grid(bronze: DataFrame) -> DataFrame:
    """Turn each raw API reply into one row per hour with wind, solar and demand."""
    newest = Window.partitionBy("ts_utc", "name").orderBy(F.col("ingested_at").desc(), F.col("source_file").desc())
    long = (
        bronze.withColumn("j", F.from_json("raw", GRID_JSON))
        .select("ingested_at", "source_file", F.col("j.unix_seconds").alias("t"), F.explode("j.production_types").alias("s"))
        .where(F.col("s.name").isin(*GRID_SERIES))
        .select("ingested_at", "source_file", F.col("s.name").alias("name"), F.explode(F.arrays_zip("t", F.col("s.data").alias("v"))).alias("x"))
        .select("ingested_at", "source_file", "name", F.timestamp_seconds("x.t").alias("ts_utc"), F.col("x.v").alias("v"))
        .where("v is not null and ts_utc is not null")
        .withColumn("rn", F.row_number().over(newest)).where("rn = 1")
    )
    wide = long.groupBy("ts_utc").pivot("name", list(GRID_SERIES)).agg(F.first("v"))
    for old, new in GRID_SERIES.items():
        wide = wide.withColumnRenamed(old, new)
    return wide


def silver_weather(bronze: DataFrame) -> DataFrame:
    """One row per hour: the forecast averaged over eight places. Hours without all eight are dropped."""
    newest = Window.partitionBy("lat", "lon", "ts_local").orderBy(F.col("ingested_at").desc(), F.col("source_file").desc())
    zipped = F.arrays_zip(F.col("p.hourly.time").alias("ts"), *[F.col(f"p.hourly.{v}{LEAD}").alias(c) for v, c in WEATHER.items()])
    rows = (
        bronze.select("ingested_at", "source_file", F.explode(F.from_json("raw", WEATHER_JSON)).alias("p"))
        .select("ingested_at", "source_file", F.col("p.latitude").alias("lat"), F.col("p.longitude").alias("lon"), F.explode(zipped).alias("x"))
        .select("ingested_at", "source_file", "lat", "lon", F.to_timestamp("x.ts", "yyyy-MM-dd'T'HH:mm").alias("ts_local"), *[F.col(f"x.{c}").alias(c) for c in WEATHER.values()])
        .dropna(subset=["ts_local", *WEATHER.values()])
        .withColumn("rn", F.row_number().over(newest)).where("rn = 1")
    )
    return (rows.groupBy("ts_local").agg(F.count("*").alias("places"), *[F.avg(c).alias(c) for c in WEATHER.values()])
            .where(F.col("places") == PLACES)
            .select(F.to_date("ts_local").alias("day"), F.hour("ts_local").alias("hour"), *WEATHER.values()))


def gold_weather(weather: DataFrame) -> DataFrame:
    """Only days with a forecast for all 24 hours."""
    return weather.join(weather.groupBy("day").count().where("count = 24").select("day"), "day")


def silver_gas(bronze: DataFrame) -> DataFrame:
    newest = Window.partitionBy("month").orderBy(F.col("ingested_at").desc(), F.col("source_file").desc())
    return (bronze.select("month", F.expr("try_cast(gas_usd_mmbtu as double)").alias("gas_usd_mmbtu"), "ingested_at", "source_file")
            .where("gas_usd_mmbtu > 0 and month rlike '^[0-9]{4}-[0-9]{2}$'")
            .withColumn("rn", F.row_number().over(newest)).where("rn = 1").select("month", "gas_usd_mmbtu"))


def market_hours(prices: DataFrame, grid: DataFrame, start: str) -> DataFrame:
    return (
        prices.where(F.col("ts_local") >= F.lit(start).cast("timestamp"))
        .join(grid, "ts_utc", "left")
        .select("ts_utc", F.to_date("ts_local").alias("day"), F.hour("ts_local").alias("hour"),
                "price_eur_mwh", "wind_mw", "solar_mw", "load_mw")
    )


def day_checks(hours: DataFrame) -> DataFrame:
    """The gate between silver and gold: one verdict per calendar day, with the reason if it fails.
    A date with no rows at all still gets a verdict, so a gap can't hide."""
    calendar = hours.agg(F.min("day").alias("a"), F.max("day").alias("b")).select(F.explode(F.expr("sequence(a, b)")).alias("day"))
    d = hours.groupBy("day").agg(
        F.count("*").alias("n"), F.countDistinct("hour").alias("n_hours"),
        F.sum(F.when(F.col("price_eur_mwh").isNull() | ~F.col("price_eur_mwh").between(PRICE_MIN, PRICE_MAX), 1).otherwise(0)).alias("bad_prices"),
        F.sum(F.when(F.col("wind_mw").isNull() | F.col("solar_mw").isNull() | F.col("load_mw").isNull(), 1).otherwise(0)).alias("no_grid"),
    )
    d = calendar.join(d, "day", "left").fillna(0, ["n", "n_hours", "bad_prices", "no_grid"])
    reason = (
        F.when((F.col("n") != 24) | (F.col("n_hours") != 24), F.concat(F.lit("needs 24 hours, has "), F.col("n")))
        .when(F.col("bad_prices") > 0, "price missing or out of range")
        .when(F.col("no_grid") > 0, "wind, solar or demand missing")
    )
    return d.withColumn("reason", reason).withColumn("passed", F.col("reason").isNull())


def quality_run(checks: DataFrame) -> DataFrame:
    """One summary row for the quality log: how many days passed, and why the others failed."""
    failed = lambda text: F.sum(F.when(F.col("reason").contains(text), 1).otherwise(0))
    return checks.agg(
        F.count("*").alias("days"), F.sum(F.col("passed").cast("int")).alias("passed"),
        failed("24 hours").alias("wrong_hours"), failed("price").alias("bad_price"), failed("wind, solar").alias("no_grid_data"),
        F.max("day").alias("newest_day"),
    ).withColumn("run_at", F.current_timestamp()).withColumn("gate_open", F.col("passed") >= 0.9 * F.col("days"))


# How many days old the newest complete day may be before a source counts as stale. Gas is a monthly average.
STALE_AFTER = {"prices": 3, "wind, solar and demand": 3, "weather forecasts": 3, "gas": 75}


def source_freshness(prices: DataFrame, grid: DataFrame, weather: DataFrame, gas: DataFrame, today: str) -> DataFrame:
    """The newest complete day of each source, and how far behind today it is. Quality says whether the data is right; this says whether it is recent."""
    whole = lambda d: d.groupBy("day").agg(F.countDistinct("hour").alias("n")).where("n = 24").agg(F.max("day").alias("newest_complete_day"))
    local = prices.where("price_eur_mwh is not null").select(F.to_date("ts_local").alias("day"), F.hour("ts_local").alias("hour"))
    athens = F.from_utc_timestamp("ts_utc", TZ)
    power = grid.dropna(subset=["wind_mw", "solar_mw", "load_mw"]).select(F.to_date(athens).alias("day"), F.hour(athens).alias("hour"))
    now = F.lit(today).cast("date")
    found = {"prices": whole(local), "wind, solar and demand": whole(power), "weather forecasts": whole(weather.where(F.col("day") <= now)),
             "gas": gas.agg(F.last_day(F.to_date(F.max("month"), "yyyy-MM")).alias("newest_complete_day"))}
    out = None
    for name, d in found.items():
        row = d.select(F.lit(name).alias("source"), "newest_complete_day", F.when(F.col("newest_complete_day").isNotNull(), F.greatest(F.datediff(now, "newest_complete_day"), F.lit(0))).alias("days_behind"),
                       F.lit(STALE_AFTER[name]).alias("stale_after_days"))
        out = row if out is None else out.unionByName(row)
    return out.withColumn("is_stale", F.coalesce(F.col("days_behind") > F.col("stale_after_days"), F.lit(True))).withColumn("checked_on", now)


def coverage(checks: DataFrame) -> DataFrame:
    """One row: which dates gold covers, and how many calendar days were left out."""
    good = F.when(F.col("passed"), F.col("day"))
    return checks.agg(F.min(good).alias("first_day"), F.max(good).alias("last_day"), F.count("*").alias("days_checked"),
                      F.count(good).alias("days_published"), F.sum(F.when(F.col("passed"), 0).otherwise(1)).alias("days_excluded"))


def describe(df: DataFrame) -> DataFrame:
    """Attach plain-English column comments. Unity Catalog shows them and Genie reads them."""
    for c in df.columns:
        df = df.withMetadata(c, {"comment": COLUMN_COMMENTS[c]})
    return df


def gold_market(hours: DataFrame, checks: DataFrame) -> DataFrame:
    return hours.join(checks.where("passed").select("day"), "day")


def make_day_result(power=330.0, capacity=790.0, efficiency=0.85, charge=(11, 12, 13), sell=(19, 20, 21)):
    """Build the per-day battery calculation. Everything is nested so Spark can ship it to workers."""

    def day_result(pdf):
        import pandas as pd

        def step(e, a, p):  # a: 0 wait, 1 charge, 2 sell
            if a == 1:
                bought = min(power, (capacity - e) / efficiency)
                return e + bought * efficiency, -bought * p
            if a == 2:
                sold = min(power, e)
                return e - sold, sold * p
            return e, 0.0

        pdf = pdf.sort_values("hour")
        p = pdf["price_eur_mwh"].tolist()
        e = habit = 0.0
        for h in range(24):
            e, cash = step(e, 1 if h in charge else 2 if h in sell else 0, p[h])
            habit += cash
        # Best plan with hindsight: keep the best cash for every reachable battery level.
        levels = {0.0: 0.0}
        for h in range(24):
            nxt = {}
            for lvl, cash in levels.items():
                for a in (0, 1, 2):
                    n, c = step(lvl, a, p[h])
                    n = round(n, 1)
                    if cash + c > nxt.get(n, float("-inf")):
                        nxt[n] = cash + c
            levels = nxt
        return pd.DataFrame([{
            "day": pdf["day"].iloc[0], "habit_profit_eur": habit, "best_profit_eur": max(levels.values()),
            "price_min": min(p), "price_max": max(p), "price_avg": sum(p) / 24,
            "wind_avg_mw": float(pdf["wind_mw"].mean()), "solar_avg_mw": float(pdf["solar_mw"].mean()),
        }])

    return day_result


DAY_SCHEMA = ("day date, habit_profit_eur double, best_profit_eur double, price_min double, price_max double, "
              "price_avg double, wind_avg_mw double, solar_avg_mw double")


def gold_battery_days(market: DataFrame) -> DataFrame:
    return market.groupBy("day").applyInPandas(make_day_result(), DAY_SCHEMA)


def gold_risk(days: DataFrame) -> DataFrame:
    """Average, bad-day and losing-day figures for all days and for three weather extremes."""
    total = Window.partitionBy()
    r = days
    for name, col in {"calmest": F.asc("wind_avg_mw"), "windiest": F.desc("wind_avg_mw"), "least_sunny": F.asc("solar_avg_mw")}.items():
        r = r.withColumn(name, F.row_number().over(Window.orderBy(col, "day")) <= F.round(F.count("*").over(total) * 0.1))
    tagged = r.withColumn("scenario", F.explode(F.array_compact(F.array(
        F.lit("all"), *[F.when(F.col(c), F.lit(c)) for c in ("calmest", "windiest", "least_sunny")]))))
    ranked = tagged.withColumn("rk", F.row_number().over(Window.partitionBy("scenario").orderBy("habit_profit_eur"))) \
                   .withColumn("n", F.count("*").over(Window.partitionBy("scenario"))) \
                   .withColumn("cut", F.floor(F.col("n") * 0.05) + 1)
    return ranked.groupBy("scenario").agg(
        F.count("*").alias("days"), F.avg("habit_profit_eur").alias("avg_profit_eur"),
        F.max(F.when(F.col("rk") == F.col("cut"), F.col("habit_profit_eur"))).alias("bad_day_profit_eur"),
        F.avg(F.when(F.col("rk") <= F.col("cut"), F.col("habit_profit_eur"))).alias("avg_of_worst_days_eur"),
        F.sum(F.when(F.col("habit_profit_eur") < -1, 1).otherwise(0)).alias("losing_days"),
    )
