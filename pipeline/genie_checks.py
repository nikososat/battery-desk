"""The Genie test: 20 questions, the SQL that gives the right answer, and a strict marker.

Right answers are worked out from the gold tables on every run, so the test stays valid when new data arrives.
"""
import datetime as dt
import re

G = "workspace.battery_gold"
QUESTIONS = [
    ("What is the average habit profit per day across all days?", f"SELECT avg(habit_profit_eur) FROM {G}.battery_days"),
    ("How many losing days are there in the 'all' scenario?", f"SELECT losing_days FROM {G}.risk_summary WHERE scenario = 'all'"),
    ("What was the highest hourly price, and on which day?", f"SELECT price_eur_mwh, day FROM {G}.market_hours ORDER BY price_eur_mwh DESC, day LIMIT 1"),
    ("What was the lowest hourly price?", f"SELECT min(price_eur_mwh) FROM {G}.market_hours"),
    ("How many days are in the battery_days table?", f"SELECT count(*) FROM {G}.battery_days"),
    ("What is the average profit in the least sunny scenario?", f"SELECT avg_profit_eur FROM {G}.risk_summary WHERE scenario = 'least_sunny'"),
    ("What is the bad day profit in the windiest scenario?", f"SELECT bad_day_profit_eur FROM {G}.risk_summary WHERE scenario = 'windiest'"),
    ("What was the total habit profit in July 2026?", f"SELECT sum(habit_profit_eur) FROM {G}.battery_days WHERE day BETWEEN '2026-07-01' AND '2026-07-31'"),
    ("On which day did the habit plan earn the most, and how much?", f"SELECT day, habit_profit_eur FROM {G}.battery_days ORDER BY habit_profit_eur DESC LIMIT 1"),
    ("On which day did the habit plan do worst, and what was the result?", f"SELECT day, habit_profit_eur FROM {G}.battery_days ORDER BY habit_profit_eur LIMIT 1"),
    ("What is the total profit of the best plan across all days?", f"SELECT sum(best_profit_eur) FROM {G}.battery_days"),
    ("On average, how much more per day does the best plan earn than the habit plan?", f"SELECT avg(best_profit_eur - habit_profit_eur) FROM {G}.battery_days"),
    ("How many hours had a price of zero or below?", f"SELECT count(*) FROM {G}.market_hours WHERE price_eur_mwh <= 0"),
    ("What is the average price at hour 20?", f"SELECT avg(price_eur_mwh) FROM {G}.market_hours WHERE hour = 20"),
    ("What is the average price at hour 13?", f"SELECT avg(price_eur_mwh) FROM {G}.market_hours WHERE hour = 13"),
    ("What is the average hourly price on Saturdays and Sundays combined?", f"SELECT avg(price_eur_mwh) FROM {G}.market_hours WHERE dayofweek(day) IN (1, 7)"),
    ("What was the highest hourly wind generation in MW?", f"SELECT max(wind_mw) FROM {G}.market_hours"),
    ("What was the average hourly demand in August 2026?", f"SELECT avg(load_mw) FROM {G}.market_hours WHERE day BETWEEN '2026-08-01' AND '2026-08-31'"),
    ("On how many days could the best plan have earned more than 200,000 euros?", f"SELECT count(*) FROM {G}.battery_days WHERE best_profit_eur > 200000"),
    ("What is the average habit profit on the 10 days with the highest average wind?", f"SELECT avg(habit_profit_eur) FROM (SELECT * FROM {G}.battery_days ORDER BY wind_avg_mw DESC LIMIT 10)"),
]


def _number(x):
    try:
        return float(re.sub(r"[,€\s]", "", str(x)))
    except ValueError:
        return None


def _matches(want, cell):
    if cell is None:
        return False
    if isinstance(want, dt.date):
        return str(cell)[:10] == want.isoformat()
    got = _number(cell)
    if got is None:
        return False
    if isinstance(want, int):  # a count must be exact
        return got == want
    return abs(got - want) <= max(0.01, abs(want) * 0.001)  # allows rounding only


def mark(expected, rows):
    """Right only if the first row of Genie's result holds every expected value."""
    return bool(rows) and all(any(_matches(w, c) for c in rows[0]) for w in expected)
