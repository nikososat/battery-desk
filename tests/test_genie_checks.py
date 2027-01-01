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
NAMES = dict(zip([q[0] for q in C.QUESTIONS], [  # column names of the kind Genie uses
    ["avg_habit_profit_eur"], ["losing_days"], ["price_eur_mwh", "day"], ["min_price"], ["num_days"], ["avg_profit_eur"], ["bad_day_profit_eur"],
    ["total_habit_profit"], ["day", "habit_profit_eur"], ["day", "habit_profit_eur"], ["total_best_profit"], ["avg_difference"], ["hours_zero_or_below"],
    ["avg_price"], ["avg(price_eur_mwh)"], ["average_price"], ["max_wind_mw"], ["avg_load_mw"], ["days_over_200k"], ["avg_habit_profit"], ["month", "total_habit_profit_eur"]]))
clean = lambda w: str(round(w, 2)) if isinstance(w, float) else str(w)
for question, sql, rules in C.QUESTIONS:
    df = s.sql(sql.replace(C.G + ".", ""))
    want = list(df.first())
    assert all(w is not None for w in want) and len(rules) == len(want), question
    names = NAMES[question]
    row = [clean(w) for w in want]
    assert C.mark(want, rules, names, [row]) == "right", (question, names)
    assert C.mark(want, rules, ["note"] + names, [["x"] + row]) == "right", "an extra column must pass"
    assert C.mark(want, rules, ["value"] * len(row), [row]) == "unclear", "a number without a clear name must not pass"
    off = [[str(w * 1.01 + 1) if isinstance(w, (int, float)) else "2020-01" + "-01" * isinstance(w, dt.date) for w in want]]
    assert C.mark(want, rules, names, off) == "wrong", "a wrong answer must fail"
    print(f"{question:85} {want}")

# Wrong answers that hold the right number by accident
R = {q: r for q, _, r in C.QUESTIONS}
total = [w for w in s.sql(C.QUESTIONS[20][1].replace(C.G + ".", "")).first()]
q21 = lambda names, row: C.mark(total, R[C.BEST_MONTH], names, [row])
amount = str(total[1])
assert q21(["month", "total_habit_profit_eur", "months_compared"], ["2026-10-01T00:00:00.000Z", amount, "12"]) == "right"
assert q21(["month", "avg_daily_profit_eur"], [total[0], amount]) == "unclear", "a total called an average"
assert q21(["month", "total_best_profit_eur"], [total[0], amount]) == "unclear", "the wrong plan"
assert q21(["months_compared", "total_habit_profit_eur"], ["10", amount]) == "unclear", "a count is not a month"
assert C.mark([8], R["How many losing days are there in the 'all' scenario?"], ["hour", "losing_days"], [["8", "9"]]) == "unclear", "hour 8 is not 8 losing days"
assert C.mark([5, 5], [("a", "z"), ("a", "z")], ["a"], [["5"]]) == "wrong", "one cell can't count twice"
assert C.mark([5], [("a", "z")], ["a"], []) == "wrong" and C.mark([5], [("a", "z")], ["a"], [[None]]) == "wrong"

# The explanation: same number, different words
T21, n = 4561228.2235294115, 12
good = ["With the **habit plan**, **October 2026** was the most profitable month, with a total profit of **€4,561,228.22**. This result is the highest of the **12 months compared**.",
        "Habit plan: October 2026 had the highest total profit, €4,561,228, a daily average of €152,041, of all 12 months compared.",
        "With the habit plan, October averaged €152,041 a day, and its total was €4.56 million, the highest of the twelve months.",
        "The daily habit plan earned a total of €4,561,228.22 in October 2026, the best of 12 months."]
bad = {"calls the total a daily average": ["With the habit plan, October 2026 had the highest daily average profit, €4,561,228.22, of the 12 months compared.",
                                           "With the habit plan, October 2026 was best of the 12 months compared. Its total was high, with an average profit of €4,561,228.22.",
                                           "In total, the habit plan earned €4,561,228 per day in October, the best of 12 months."],
       "does not say that the profit is a total": ["With the habit plan, October 2026 earned €4,561,228.22, the highest of the 12 months compared."],
       "does not name the habit plan": ["October 2026 had the highest total profit, €4,561,228.22, of the 12 months compared."],
       "does not say how many months were compared": [  # Genie's own words on 31 December, before its instructions were improved
           "With the habit plan, **October 2026** had the highest total profit of the months compared, with a total profit of **€4,561,228.22**. This result represents the best monthly performance for the habit plan in the periods analyzed."],
       "suggests the data has only one month": ["With the habit plan, October 2026 had a total profit of €4,561,228.22. Only one month is shown, not 12 months."]}
for text in good:
    assert C.explained(text, n, T21) == [], (C.explained(text, n, T21), text)
for problem, texts in bad.items():
    for text in texts:
        assert problem in C.explained(text, n, T21), (problem, C.explained(text, n, T21), text)

# Two real sentences from the run of 31 December, and two good ones
assert C.odd_count("The best plan could have earned more than **200,000 euros** on **41 days** out of the **1 day compared**.")
assert C.odd_count("There are **8 losing days**. This value is based on the single period shown in the data.")
assert not C.odd_count("the peak wind output for a single hour among all periods compared") and not C.odd_count("out of the **351 days compared**")

# The separate score for the words. First, Genie's real answers from two runs on Databricks.
import csv
def scores(name):
    out = {}
    for r, (q, sql, _) in zip(csv.DictReader(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "genie_answers", name), encoding="utf-8")), C.QUESTIONS):
        assert r["question"] == q
        kinds = [type(w) for w in s.sql(sql.replace(C.G + ".", "")).first()]
        parts = r["expected"].split(", ")
        want = [dt.date.fromisoformat(x) if k is dt.date else k(x) for k, x in zip(kinds, parts)]
        found = C.explanation(q, r["genie_text"], want, 351, 12)
        if found: out[int(r["question_no"])] = found
    print(name, out)
    return out
assert scores("1-january.csv") == {7: ["does not name the habit plan", "does not say that about 1 day in 20 is worse", "calls the bad day the worst day"]}
early = scores("31-december.csv"); assert {2, 7, 19} <= set(early) and 21 not in early
assert scores("1-january-two-scores.csv") == {}
# Then the bad-day figure: same number, different words
say = lambda text: C.explanation(C.BAD_DAY, text, [-405.8941176470689], 351, 12)
assert say("With the habit plan, a bad day in the windiest scenario is a loss of €405.89: about 1 day in 20 is even worse.") == []
assert say("For the habit plan it is -405.89 EUR, the 5th percentile of daily profit, not the lowest profit.") == []
assert say("For the habit plan it is -405.89 EUR, the lowest daily profit, about 1 day in 20.") == ["calls the bad day the worst day"]
assert say("For the habit plan it is -512.00 EUR, and about 1 day in 20 is worse.") == ["does not state -405.8941176470689"]
july, avg = C.QUESTIONS[7][0], C.QUESTIONS[0][0]
assert C.explanation(july, "The habit plan earned a total of €3,008,946.62 in July.", [3008946.617], 351, 12) == []
assert C.explanation(july, "The habit plan earned a daily average of €3,008,946.62 in July, in total.", [3008946.617], 351, 12) == ["calls the total a daily average"]
assert C.explanation(avg, "On average, days differ. The habit plan made a total of €107,514.65.", [107514.65], 351, 12) == ["calls the average a total"]
print("GENIE CHECKS PASSED")
