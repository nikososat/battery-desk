"""The Genie test: 21 questions, the SQL that gives the right answer, a strict marker for the numbers, and a separate one for the words.

Right answers are worked out from the gold tables on every run, so the test stays valid when new data arrives.
"""
import datetime as dt
import itertools
import re

G = "workspace.battery_gold"
BEST_MONTH = "Which month was most profitable?"
# For every expected value: words the name of its column must have, and words it must not have.
# So 8 losing days can't be matched by "hour 8", and an average can't pass as a total.
AVG, DAY = "avg|average|mean", ("day|date", "days|count|num|profit")
QUESTIONS = [
    ("What is the average habit profit per day across all days?", f"SELECT avg(habit_profit_eur) FROM {G}.battery_days", [(AVG, "best|price")]),
    ("How many losing days are there in the 'all' scenario?", f"SELECT losing_days FROM {G}.risk_summary WHERE scenario = 'all'", [("los|negative", "avg|average|profit_eur")]),
    ("What was the highest hourly price, and on which day?", f"SELECT price_eur_mwh, day FROM {G}.market_hours ORDER BY price_eur_mwh DESC, day LIMIT 1", [("price|max|high", "avg|average|min|low"), DAY]),
    ("What was the lowest hourly price?", f"SELECT min(price_eur_mwh) FROM {G}.market_hours", [("price|min|low", "avg|average|max|high")]),
    ("How many days are in the battery_days table?", f"SELECT count(*) FROM {G}.battery_days", [("day|count|num|total", "profit|price")]),
    ("What is the average profit in the least sunny scenario?", f"SELECT avg_profit_eur FROM {G}.risk_summary WHERE scenario = 'least_sunny'", [(AVG, "best|bad|worst")]),
    ("What is the bad day profit in the windiest scenario?", f"SELECT bad_day_profit_eur FROM {G}.risk_summary WHERE scenario = 'windiest'", [("bad|percentile|p0?5", "avg|average|worst")]),
    ("What was the total habit profit in July 2026?", f"SELECT sum(habit_profit_eur) FROM {G}.battery_days WHERE day BETWEEN '2026-07-01' AND '2026-07-31'", [("profit|total|sum", "best|avg|average|mean")]),
    ("On which day did the habit plan earn the most, and how much?", f"SELECT day, habit_profit_eur FROM {G}.battery_days ORDER BY habit_profit_eur DESC LIMIT 1", [DAY, ("profit|earn|result", "best_p|best p|avg|average")]),
    ("On which day did the habit plan do worst, and what was the result?", f"SELECT day, habit_profit_eur FROM {G}.battery_days ORDER BY habit_profit_eur LIMIT 1", [DAY, ("profit|earn|result|loss", "best_p|best p|avg|average")]),
    ("What is the total profit of the best plan across all days?", f"SELECT sum(best_profit_eur) FROM {G}.battery_days", [("profit|total|sum", "habit|avg|average|mean")]),
    ("On average, how much more per day does the best plan earn than the habit plan?", f"SELECT avg(best_profit_eur - habit_profit_eur) FROM {G}.battery_days", [("avg|average|mean|diff|more|extra|gap|advantage", "total|sum")]),
    ("How many hours had a price of zero or below?", f"SELECT count(*) FROM {G}.market_hours WHERE price_eur_mwh <= 0", [("hour|count|num|zero", "avg|average")]),
    ("What is the average price at hour 20?", f"SELECT avg(price_eur_mwh) FROM {G}.market_hours WHERE hour = 20", [(AVG, "max|min|profit")]),
    ("What is the average price at hour 13?", f"SELECT avg(price_eur_mwh) FROM {G}.market_hours WHERE hour = 13", [(AVG, "max|min|profit")]),
    ("What is the average hourly price on Saturdays and Sundays combined?", f"SELECT avg(price_eur_mwh) FROM {G}.market_hours WHERE dayofweek(day) IN (1, 7)", [(AVG, "max|min|profit")]),
    ("What was the highest hourly wind generation in MW?", f"SELECT max(wind_mw) FROM {G}.market_hours", [("wind|max|high", "avg|average|solar|load|price")]),
    ("What was the average hourly demand in August 2026?", f"SELECT avg(load_mw) FROM {G}.market_hours WHERE day BETWEEN '2026-08-01' AND '2026-08-31'", [(AVG, "max|min|price|profit")]),
    ("On how many days could the best plan have earned more than 200,000 euros?", f"SELECT count(*) FROM {G}.battery_days WHERE best_profit_eur > 200000", [("day|count|num", "avg|average")]),
    ("What is the average habit profit on the 10 days with the highest average wind?", f"SELECT avg(habit_profit_eur) FROM (SELECT * FROM {G}.battery_days ORDER BY wind_avg_mw DESC LIMIT 10)", [(AVG, "best|price")]),
    (BEST_MONTH, f"SELECT date_format(day, 'yyyy-MM') AS month, sum(habit_profit_eur) FROM {G}.battery_days GROUP BY 1 ORDER BY 2 DESC LIMIT 1", [("month", "count|num|compared|total"), (r"(total|sum).*profit|profit.*(total|sum)", "best|avg|average|mean|daily|per.day")]),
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


def _named(rule, column):
    must, never = rule
    name = str(column).lower()
    return bool(re.search(must, name)) and not re.search(never, name)


def mark(expected, rules, columns, rows):
    """right: every expected value is in the first row, each in its own column with a fitting name.
    unclear: the values are there, but a column name doesn't say what they are. wrong: a value is missing."""
    if not rows:
        return "wrong"
    row = rows[0]

    def fits(names_too):
        return any(all(_matches(w, row[i]) and (not names_too or _named(r, columns[i])) for w, r, i in zip(expected, rules, places))
                   for places in itertools.permutations(range(len(row)), len(expected)))

    return "right" if len(columns) == len(row) and fits(True) else "unclear" if fits(False) else "wrong"


AMOUNT = re.compile(r"(?<![\d.,])-?\d+(?:,\d{3})*(?:\.\d+)?(?:\s*(?:million|m)\b)?")
PER_DAY = re.compile(r"\baverag|\bmean\b|\b(per|a|each|every) day\b|/\s*day|\bdaily\b(?! habit)")


def _value(text):
    millions = re.search(r"(million|m)$", text)
    return _number(re.sub(r"\s*(million|m)$", "", text)) * (1e6 if millions else 1)


def _words_around(t, total):
    """The words that describe the total where the text states it, such as "a total profit of ... in October"."""
    found, before = [], 0
    for m in AMOUNT.finditer(t):
        value = _value(m.group())
        if abs(value - total) <= abs(total) * 0.005:  # allows "4.56 million"
            start = max(before, max((x.end() for x in re.finditer(r"[.!?](?=\s)", t[:m.start()])), default=0))
            left = t[start:m.start()]
            if start == before and before:  # skip the end of the phrase about the amount before this one
                left = re.split(r"[,;()]|\b(?:and|or|with|which)\b", left, maxsplit=1)[-1]
            found.append(left + " " + re.split(r"[,;()!?]|\.(?=\s|$)|\b(?:and|or|with|which)\b|\d", t[m.end():], maxsplit=1)[0])
        if abs(value) >= 10000 or "." in m.group():
            before = m.end()
    return found


def explained(text, months, total):
    """Checks the words, not only the number: the habit plan, a total that isn't called an average, and how many months were compared.
    Returns a list of what is missing or misleading. An empty list means the explanation is complete."""
    t = " ".join(re.sub(r"[*_`]", " ", text or "").lower().split())
    problems, around = [], _words_around(t, total)
    if "habit" not in t:
        problems.append("does not name the habit plan")
    if not re.search(r"\btotal", t):
        problems.append("does not say that the profit is a total")
    if any(PER_DAY.search(w) for w in around) or (not around and PER_DAY.search(t)):
        problems.append("calls the total a daily average")
    if not re.search(rf"\b({months}|{WORDS[months] if months < len(WORDS) else months})\s+(\w+\s+)?months\b", t):
        problems.append("does not say how many months were compared")
    if months > 1 and re.search(r"\b(only|just)\s+(one|1|a single)\s+month|\b(one|single)\s+month\s+(is|was)\s+(shown|available|present)", t):
        problems.append("suggests the data has only one month")
    return problems


def odd_count(text):
    """For every question: a result with one row doesn't mean that only one day or month was compared."""
    t = " ".join(re.sub(r"[*_`]", " ", text or "").lower().split())
    if re.search(r"\b(1|one|single) (day|month|period|hour)s?( was| is| were)? (compared|shown|available|present)|\bonly (1|one|a single) (day|month|period)\b", t):
        return ["says that only one day or period was compared"]
    return []


# What the words must get right for each question: the plan they name, total or average, and how many days were compared.
HABIT, BEST = "habit", "best plan"
BAD_DAY = "What is the bad day profit in the windiest scenario?"
WORDS_FOR = {
    "What is the average habit profit per day across all days?": ([HABIT], "average", False),
    "What is the average profit in the least sunny scenario?": ([HABIT], "average", False),
    BAD_DAY: ([HABIT], None, False),
    "What was the total habit profit in July 2026?": ([HABIT], "total", False),
    "On which day did the habit plan earn the most, and how much?": ([HABIT], None, True),
    "On which day did the habit plan do worst, and what was the result?": ([HABIT], None, True),
    "What is the total profit of the best plan across all days?": ([BEST], "total", False),
    "On average, how much more per day does the best plan earn than the habit plan?": ([HABIT, BEST], "average", False),
    "What is the average price at hour 20?": ([], "average", False),
    "What is the average price at hour 13?": ([], "average", False),
    "What is the average hourly price on Saturdays and Sundays combined?": ([], "average", False),
    "What was the average hourly demand in August 2026?": ([], "average", False),
    "What is the average habit profit on the 10 days with the highest average wind?": ([HABIT], "average", False),
}


def _states(want, t):
    """Does the text give this value? Dates and months may be written out, and numbers may be rounded."""
    if isinstance(want, dt.date):
        name = MONTHS[want.month - 1]
        return want.isoformat() in t or bool(re.search(rf"\b{want.day}(st|nd|rd|th)? {name}\b|\b{name} {want.day}\b", t))
    if isinstance(want, str):
        return want in t or MONTHS[int(want[5:]) - 1] in t
    if isinstance(want, int) and want < len(WORDS) and re.search(rf"\b{WORDS[want]}\b", t):
        return True
    near = 0 if isinstance(want, int) else max(0.01, abs(want) * 0.005)
    return any(abs(abs(_value(m.group())) - abs(want)) <= near for m in AMOUNT.finditer(t))  # a loss may be written without a minus


def explanation(question, text, expected, days, months):
    """Scores the words of any answer, separately from its numbers. Returns what is wrong; an empty list means nothing was found."""
    t = " ".join(re.sub(r"[*_`]", " ", text or "").lower().replace("\u2212", "-").split())
    problems = [f"does not state {want}" for want in expected if not _states(want, t)] + odd_count(text)
    if question == BEST_MONTH:
        return problems + explained(text, months, expected[1])
    plans, kind, compared = WORDS_FOR.get(question, ([], None, False))
    problems += [f"does not name the {plan.replace(' plan', '')} plan" for plan in plans if plan not in t]
    around = _words_around(t, expected[0]) if kind else []
    if kind == "total":
        if not re.search(r"\btotal|\bsum\b", t):
            problems.append("does not say that it is a total")
        if any(PER_DAY.search(w) for w in around):
            problems.append("calls the total a daily average")
    if kind == "average":
        if not re.search(r"\baverag|\bmean\b", t):
            problems.append("does not say that it is an average")
        if any("total" in w and not re.search(r"\baverag|\bmean\b", w) for w in around):
            problems.append("calls the average a total")
    if compared and not re.search(rf"\b{days}\s+(\w+\s+)?days\b", t):
        problems.append("does not say how many days were compared")
    if question == BAD_DAY:  # the 5th percentile, not the minimum
        if not re.search(r"\b(1|one)( day)? (in|out of)( every)? (20|twenty)\b|\b(5th|fifth) percentile|\b5 ?%|\b(5|five) percent", t):
            problems.append("does not say that about 1 day in 20 is worse")
        if re.search(r"(?<!not )(?<!not the )\b(lowest|worst|minimum)\b(?! (5|five)\b)", t):
            problems.append("calls the bad day the worst day")
    return problems
