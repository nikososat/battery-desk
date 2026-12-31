"""Battery Desk app: serves the page, the gold data and Genie answers."""
import datetime as dt
import json
import logging
import os
import threading
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel, Field

log = logging.getLogger("battery-desk")
app = FastAPI()
HERE = os.path.dirname(os.path.abspath(__file__))
CACHE_SECONDS = 600
_cache = {}
_lock = threading.Lock()
_client = None

# One JSON text per day, with 24 values per series in hour order.
DAYS_SQL = """
SELECT to_json(named_struct('d', cast(day AS string),
         'p', transform(h, x -> round(x.price_eur_mwh, 2)), 'w', transform(h, x -> cast(x.wind_mw AS int)),
         's', transform(h, x -> cast(x.solar_mw AS int)), 'l', transform(h, x -> cast(x.load_mw AS int)))) AS j
FROM (SELECT day, array_sort(collect_list(struct(hour, price_eur_mwh, wind_mw, solar_mw, load_mw))) AS h
      FROM {table} GROUP BY day)
ORDER BY day
"""

WEATHER_SQL = """
SELECT to_json(named_struct('d', cast(day AS string),
         't', transform(h, x -> cast(round(x.temp_c) AS int)), 'w', transform(h, x -> cast(round(x.wind_kmh) AS int)),
         'r', transform(h, x -> cast(round(x.sun_wm2) AS int)), 'c', transform(h, x -> cast(round(x.cloud_pct) AS int)))) AS j
FROM (SELECT day, array_sort(collect_list(struct(hour, temp_c, wind_kmh, sun_wm2, cloud_pct))) AS h
      FROM {table} GROUP BY day)
ORDER BY day
"""
COVERAGE_SQL = ("SELECT to_json(named_struct('first', cast(first_day AS string), 'last', cast(last_day AS string), "
                "'published', days_published, 'excluded', days_excluded)) AS j FROM {table}")
FRESH_SQL = ("SELECT to_json(named_struct('source', source, 'newest', cast(newest_complete_day AS string), 'stale', is_stale, "
             "'checked', cast(checked_on AS string))) AS j FROM {table}")
GAS_SQL = "SELECT to_json(named_struct('m', month, 'v', gas_usd_mmbtu)) AS j FROM {table} ORDER BY month"


def client():
    global _client
    if _client is None:
        _client = WorkspaceClient()
    return _client


def fetch(sql, table):
    w = client()
    r = w.statement_execution.execute_statement(
        warehouse_id=os.environ["WAREHOUSE_ID"], statement=sql.format(table=f"workspace.battery_gold.{table}"), wait_timeout="50s")
    deadline = time.time() + 180  # a sleeping warehouse needs time to wake
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING) and time.time() < deadline:
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"query {r.status.state}: {r.status.error}")
    rows, part = [], r.result
    while part:
        rows += [x[0] for x in part.data_array or []]
        part = w.statement_execution.get_statement_result_chunk_n(r.statement_id, part.next_chunk_index) if part.next_chunk_index else None
    if not rows:
        raise RuntimeError("gold table is empty")
    return "[" + ",".join(rows) + "]"


def cached(name, sql, table, shape=lambda body: body):
    """Read a gold table at most once every ten minutes."""
    with _lock:
        hit = _cache.get(name)
        if hit is None or time.time() - hit[0] > CACHE_SECONDS:
            try:
                hit = _cache[name] = (time.time(), shape(fetch(sql, table)))
            except Exception:
                log.exception("could not read %s", table)
                raise HTTPException(503, "The gold table could not be read. See the app logs.")
        return Response(hit[1], media_type="application/json")


@app.get("/days.json")
def days():
    return cached("days", DAYS_SQL, "market_hours")


@app.get("/weather.json")
def weather():
    return cached("weather", WEATHER_SQL, "weather_forecast", lambda b: json.dumps({r.pop("d"): r for r in json.loads(b)}))


@app.get("/gas.json")
def gas():
    return cached("gas", GAS_SQL, "gas_monthly", lambda b: json.dumps({r["m"]: r["v"] for r in json.loads(b)}))


@app.get("/coverage.json")
def coverage():
    return cached("coverage", COVERAGE_SQL, "data_coverage", lambda b: json.dumps(json.loads(b)[0]))


@app.get("/freshness.json")
def freshness():
    return cached("freshness", FRESH_SQL, "source_freshness")


@app.get("/config.json")
def config():
    return {"genie": bool(os.environ.get("GENIE_SPACE_ID"))}


class Question(BaseModel):
    text: str = Field(min_length=3, max_length=300)


@app.post("/ask")
def ask(q: Question):
    space = os.environ.get("GENIE_SPACE_ID")
    if not space:
        raise HTTPException(404, "Genie is not connected.")
    try:
        genie = client().genie
        m = genie.start_conversation_and_wait(space, q.text, timeout=dt.timedelta(seconds=90))
        text, about, table = [], [], None
        for a in m.attachments or []:
            if a.text and a.text.content:
                text.append(a.text.content)
            if a.query:
                if a.query.description:
                    about.append(a.query.description)
                s = genie.get_message_attachment_query_result(m.space_id, m.conversation_id, m.id, a.attachment_id).statement_response
                if s and s.result and s.manifest:
                    table = {"columns": [c.name for c in s.manifest.schema.columns], "rows": (s.result.data_array or [])[:10]}
        return {"text": "\n".join(text or about) or "Genie had no answer to that.", "table": table}
    except Exception:
        log.exception("Genie failed")
        raise HTTPException(502, "Genie could not answer. Try again in a moment.")


@app.get("/")
def home():
    return FileResponse(os.path.join(HERE, "static", "index.html"))


@app.get("/trader")
def trader():
    return FileResponse(os.path.join(HERE, "static", "trader.html"))
