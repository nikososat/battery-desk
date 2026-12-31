"""Tests the app with a stand-in for Databricks. Usage: python tests/test_app.py [days.json] [--serve]"""
import json, os, sys, types as t
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app"))
import app as A
from databricks.sdk.service.sql import StatementState as S
from fastapi.testclient import TestClient
given = [a for a in sys.argv[1:] if a.endswith(".json")]
source = given[0] if given else os.path.join(os.path.dirname(os.path.abspath(__file__)), "app_data", "days.json")
rows = [[json.dumps(d)] for d in json.load(open(source))]
folder = os.path.dirname(os.path.abspath(source))
def side(name): p = os.path.join(folder, name); return json.load(open(p)) if os.path.exists(p) else {}
extra = {"weather_forecast": [[json.dumps({"d": d, **v})] for d, v in side("weather.json").items()], "gas_monthly": [[json.dumps({"m": m, "v": v})] for m, v in side("gas.json").items()]}
cover = {"first": "2026-01-01", "last": "2026-12-21", "published": 348, "excluded": 9}
fresh = [{"source": n, "newest": d, "stale": st, "checked": "2026-12-31"} for n, d, st in (("prices", "2026-12-22", True), ("wind, solar and demand", "2026-12-21", True), ("weather forecasts", "2026-12-28", False), ("gas", None, True))]
extra |= {"data_coverage": [[json.dumps(cover)]], "source_freshness": [[json.dumps(f)] for f in fresh]}
N = t.SimpleNamespace; calls = []
class SQL:
    fail = False
    def execute_statement(self, **k):
        calls.append(k)
        for name, r in extra.items():
            if name in k["statement"]: return N(statement_id=name, status=N(state=S.SUCCEEDED, error=None), result=N(data_array=r, next_chunk_index=None))
        return N(statement_id="1", status=N(state=S.FAILED if self.fail else S.PENDING, error="x"), result=None)
    def get_statement(self, i): return N(statement_id="1", status=N(state=S.SUCCEEDED, error=None), result=N(data_array=rows[:200], next_chunk_index=1))
    def get_statement_result_chunk_n(self, i, n): return N(data_array=rows[200:], next_chunk_index=None)
class Genie:
    def start_conversation_and_wait(self, space, q, timeout): return N(space_id=space, conversation_id="c", id="m", attachments=[N(text=N(content="The **average profit** was **107983.86037417834 EUR** on <b>x</b>.\n- `one` item"), query=None), N(text=None, attachment_id="a", query=N(description="Profit by month"))])
    def get_message_attachment_query_result(self, *a): return N(statement_response=N(manifest=N(schema=N(columns=[N(name="day"), N(name="avg_profit_eur"), N(name="losing_days"), N(name="price_eur_mwh")])), result=N(data_array=[["2026-12-04", "107983.86037417834", "8", None]])))
sql = SQL(); A._client = N(statement_execution=sql, genie=Genie()); os.environ["WAREHOUSE_ID"] = "w"
c = TestClient(A.app)
sql.fail = True; assert c.get("/days.json").status_code == 503
sql.fail = False; r = c.get("/days.json"); assert r.status_code == 200 and len(r.json()) == len(rows)
n = len(calls); c.get("/days.json"); assert len(calls) == n, "second read should come from the cache"
assert "Ask the desk" in c.get("/").text and "energy trader" in c.get("/trader").text
assert c.get("/weather.json").json() == side("weather.json") and c.get("/gas.json").json() == side("gas.json")
assert c.get("/coverage.json").json() == cover and c.get("/freshness.json").json() == fresh
assert c.get("/config.json").json() == {"genie": False}
assert c.post("/ask", json={"text": "hello there"}).status_code == 404
os.environ["GENIE_SPACE_ID"] = "g"; a = c.post("/ask", json={"text": "hello there"}).json(); assert a["table"]["rows"][0][2] == "8" and "Profit by month" not in a["text"]
assert c.post("/ask", json={"text": "x" * 301}).status_code == 422
print("APP CHECKS PASSED")
if "--serve" in sys.argv:
    import uvicorn; uvicorn.run(A.app, port=8124, log_level="error")
