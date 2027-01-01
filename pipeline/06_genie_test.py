# Databricks notebook source
# MAGIC %md
# MAGIC # 6. Test Genie: 21 questions with known answers
# MAGIC Asks the **Battery Desk** Genie Agent 21 questions, works out the right answers with SQL, and saves every result
# MAGIC to `workspace.battery_checks.genie_answers`. It gives two scores:
# MAGIC - **Numbers:** right, unclear (the right number is in a column whose name doesn't say what it is) or wrong.
# MAGIC - **Explanations:** the words must state the same number, name the plan, not mix up totals and averages, and not misread the "bad day" figure.
# MAGIC
# MAGIC The explanation rules look for known mistakes, so a clean score doesn't prove that every sentence is perfect. It takes about 5 to 10 minutes, because it asks slowly on purpose.

# COMMAND ----------
import os, sys, time, datetime as dt
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, "/Workspace" + os.path.dirname(here))
from databricks.sdk import WorkspaceClient
from genie_checks import MONTHS_SQL, QUESTIONS, explanation, mark

GENIE_NAME = "Battery Desk"
SECONDS_BETWEEN_QUESTIONS = 13
api = WorkspaceClient().api_client

spaces, token = [], None
while True:
    page = api.do("GET", "/api/2.0/genie/spaces", query={"page_token": token} if token else {})
    spaces += page.get("spaces", [])
    token = page.get("next_page_token")
    if not token:
        break
found = [s for s in spaces if s["title"].strip().lower() == GENIE_NAME.lower()]
if len(found) != 1:
    raise ValueError(f"Expected one Genie Agent called '{GENIE_NAME}', found {len(found)}. You have: {[s['title'] for s in spaces]}")
space = f"/api/2.0/genie/spaces/{found[0]['space_id']}"

# COMMAND ----------
def ask(question):
    """Ask in a new conversation. Returns Genie's text, its SQL, and the column names and rows of its result."""
    m = api.do("POST", f"{space}/start-conversation", body={"content": question})
    path = f"{space}/conversations/{m['conversation_id']}/messages/{m['message_id']}"
    end, wait = time.time() + 180, 2
    while True:
        msg = api.do("GET", path)
        if msg["status"] == "COMPLETED":
            break
        if msg["status"] in ("FAILED", "CANCELLED") or time.time() > end:
            raise RuntimeError(f"Genie ended with status {msg['status']}: {msg.get('error')}")
        time.sleep(wait)
        wait = min(wait * 1.5, 10)
    text, sql, columns, rows = [], None, [], []
    for a in msg.get("attachments") or []:
        if (a.get("text") or {}).get("content"):
            text.append(a["text"]["content"])
        if (a.get("query") or {}).get("query"):
            sql = a["query"]["query"]
            r = api.do("GET", f"{path}/attachments/{a['attachment_id']}/query-result")["statement_response"]
            rows = (r.get("result") or {}).get("data_array") or []
            columns = [c["name"] for c in ((r.get("manifest") or {}).get("schema") or {}).get("columns", [])]
    return "\n".join(text), sql, columns, rows

# COMMAND ----------
run_at, results = dt.datetime.now(dt.timezone.utc), []
months = spark.sql(MONTHS_SQL).first()[0]
days = spark.sql("SELECT count(*) FROM workspace.battery_gold.battery_days").first()[0]
for n, (question, truth_sql, rules) in enumerate(QUESTIONS, 1):
    expected = list(spark.sql(truth_sql).first())
    started, text, sql, columns, rows, error = time.time(), "", None, [], [], None
    for attempt in range(3):
        try:
            text, sql, columns, rows = ask(question)
            error = None
            break
        except Exception as e:  # a busy service gets two more tries; a wrong answer gets none
            error = f"{type(e).__name__}: {e}"[:500]
            time.sleep(30 * (attempt + 1))
    outcome = "error" if error else mark(expected, rules, columns, rows)
    missing = None if error else "; ".join(explanation(question, text, expected, days, months)) or "none"
    seconds = round(time.time() - started, 1)
    results.append((run_at, n, question, ", ".join(map(str, expected)), ", ".join(map(str, rows[0])) if rows else None,
                    outcome, text, sql, error, seconds, missing, ", ".join(columns)))
    print(f"{n:2} {outcome:7} {question}" + ("" if missing in (None, "none") else f"  Explanation: {missing}"))
    time.sleep(max(0, SECONDS_BETWEEN_QUESTIONS - (time.time() - started)))

# COMMAND ----------
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.battery_checks")
out = spark.createDataFrame(results, "run_at timestamp, question_no int, question string, expected string, genie_first_row string, "
                                     "outcome string, genie_text string, genie_sql string, error string, seconds double, "
                                     "explanation_problems string, genie_columns string")
out.write.mode("append").option("mergeSchema", "true").saveAsTable("workspace.battery_checks.genie_answers")
count = lambda o: sum(r[5] == o for r in results)
print(f"GENIE SCORE: {count('right')} of {len(results)} right, {count('unclear')} unclear, {count('wrong')} wrong, {count('error')} errors")
print(f"EXPLANATION SCORE: {sum(r[10] == 'none' for r in results)} of {len(results)} without problems")
display(out.select("question_no", "outcome", "explanation_problems", "question", "expected", "genie_columns", "genie_first_row", "genie_text", "seconds").orderBy("question_no"))
