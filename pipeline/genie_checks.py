"""The Genie test: 21 questions, the SQL that gives the right answer, and a strict marker.

Right answers are worked out from the gold tables on every run, so the test stays valid when new data arrives.
"""
import datetime as dt
import re

G = "workspace.battery_gold"
BEST_MONTH = "Which month was most profitable?"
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
    (BEST_MONTH, f"SELECT date_format(day, 'yyyy-MM') AS month, sum(habit_profit_eur) FROM {G}.battery_days GROUP BY 1 ORDER BY 2 DESC LIMIT 1"),
]
MONTHS_SQL = f"SELECT count(DISTINCT date_format(day, 'yyyy-MM')) FROM {G}.battery_days"
MONTHS = "january february march april may june july august september october november december".split()
WORDS = "zero one two three four five six seven eight nine ten eleven twelve".split()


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
    if isinstance(want, str):  # a month such as 2026-10, which Genie may also write as October 2026 or 10
        text, name = str(cell).strip().lower(), MONTHS[int(want[5:]) - 1]
        return text[:7] == want or text in (str(int(want[5:])), name, name[:3], f"{name} {want[:4]}", f"{name[:3]} {want[:4]}")
    got = _number(cell)
    if got is None:
        return False
    if isinstance(want, int):  # a count must be exact
        return got == want
    return abs(got - want) <= max(0.01, abs(want) * 0.001)  # allows rounding only


def mark(expected, rows):
    """Right only if the first row of Genie's result holds every expected value."""
    return bool(rows) and all(any(_matches(w, c) for c in rows[0]) for w in expected)


def explained(text, months):
    """Checks the words, not only the number: which plan, total or average, and how many months were compared.
    Returns a list of what is missing or misleading. An empty list means the explanation is complete."""
    t = " ".join(re.sub(r"[*_`]", " ", text or "").lower().split())
    problems = []
    if "habit" not in t:
        problems.append("does not name the plan")
    if not re.search(r"\btotal|\baverage", t):
        problems.append("does not say total or average")
    if not re.search(rf"\b({months}|{WORDS[months] if months < len(WORDS) else months})\s+(\w+\s+)?months\b", t):
        problems.append("does not say how many months were compared")
    if months > 1 and re.search(r"\b(only|just)\s+(one|1|a single)\s+month|\b(one|single)\s+month\s+(is|was)\s+(shown|available|present)", t):
        problems.append("suggests the data has only one month")
    return problems
