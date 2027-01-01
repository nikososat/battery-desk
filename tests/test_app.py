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
ID = ["r1"]; N = t.SimpleNamespace; calls = []
class SQL:
    fail, switch = False, []
    def execute_statement(self, **k):
        calls.append(k["statement"])
        if "release_info" in k["statement"]:
            if self.switch and len(calls) > 1: ID[0] = self.switch.pop()  # a pipeline run publishes while the app is reading
            return N(statement_id="r", status=N(state=S.FAILED if self.fail else S.SUCCEEDED, error="x"), result=N(data_array=[[json.dumps({"id": ID[0]})]], next_chunk_index=None))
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
sql.fail = True; assert c.get("/snapshot.json").status_code == 503
sql.fail = False; r = c.get("/snapshot.json"); got = r.json(); assert r.status_code == 200 and len(got["days"]) == len(rows) and got["release"] == "r1"
assert got["weather"] == side("weather.json") and got["gas"] == side("gas.json") and got["coverage"] == cover and got["freshness"] == fresh
n = len(calls); c.get("/snapshot.json"); assert len(calls) == n, "second read should come from the held snapshot"
def later(): A._held["at"] -= 601
later(); c.get("/snapshot.json"); assert len(calls) == n + 1, "the same release needs only one look at the ID"
later(); ID[0] = "r2"; n = len(calls); assert c.get("/snapshot.json").json()["release"] == "r2" and len(calls) == n + 7
# A run publishes r3 while the app reads r2: the mixed read must be thrown away, and everything read again.
later(); ID[0] = "r2b"; sql.switch = ["r3", "r2b"]; n = len(calls); assert c.get("/snapshot.json").json()["release"] == "r3" and len(calls) == n + 13
# If gold can't be read, pages keep the last complete release.
later(); sql.fail = True; r = c.get("/snapshot.json"); assert r.status_code == 200 and r.json()["release"] == "r3"; sql.fail = False
assert "Ask the desk" in c.get("/").text and "energy trader" in c.get("/trader").text
assert c.get("/config.json").json() == {"genie": False}
assert c.post("/ask", json={"text": "hello there"}).status_code == 404
os.environ["GENIE_SPACE_ID"] = "g"; a = c.post("/ask", json={"text": "hello there"}).json(); assert a["table"]["rows"][0][2] == "8" and "Profit by month" not in a["text"]
assert a["release"] == ID[0]
# A newer release while the page is open: Genie's reply names it, and the next page load gets it at once.
later(); c.get("/snapshot.json"); ID[0] = "r4"; a = c.post("/ask", json={"text": "hello there"}).json()
assert a["release"] == "r4" and A._held["release"] != "r4" and c.get("/snapshot.json").json()["release"] == "r4"
# A release that arrives while Genie is answering can't be named. If the ID can't be read, the answer is still shown.
sql.switch = ["r5", "r4"]; assert c.post("/ask", json={"text": "hello there"}).json()["release"] is None
sql.switch = []; sql.fail = True; a = c.post("/ask", json={"text": "hello there"}).json(); assert a["release"] is None and a["text"]; sql.fail = False
assert c.post("/ask", json={"text": "x" * 301}).status_code == 422
print("APP CHECKS PASSED")
if "--serve" in sys.argv:
    import uvicorn; uvicorn.run(A.app, port=8124, log_level="error")
