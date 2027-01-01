"""Battery Desk app: serves the page, the gold data and Genie answers."""
import datetime as dt
import json
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from fastapi import FastAPI, HTTPException
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel, Field

log = logging.getLogger("battery-desk")
app = FastAPI()
app.add_middleware(GZipMiddleware, minimum_size=1000)
HERE = os.path.dirname(os.path.abspath(__file__))
CACHE_SECONDS = 600
_held = None  # the snapshot every page is served from: {"at": time, "release": id, "body": json text}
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
RELEASE_SQL = "SELECT to_json(named_struct('id', release_id)) AS j FROM {table}"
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


def release():
    return json.loads(fetch(RELEASE_SQL, "release_info"))[0]["id"]


TABLES = {"days": (DAYS_SQL, "market_hours"), "weather": (WEATHER_SQL, "weather_forecast"), "gas": (GAS_SQL, "gas_monthly"),
          "coverage": (COVERAGE_SQL, "data_coverage"), "freshness": (FRESH_SQL, "source_freshness")}


def read_snapshot(before):
    """Read every table between two looks at the release ID. The pipeline switches all gold tables and the ID in one
    transaction, so if the ID is the same before and after, everything read in between belongs to that release."""
    for _ in range(3):
        with ThreadPoolExecutor(len(TABLES)) as pool:
            jobs = {name: pool.submit(fetch, *source) for name, source in TABLES.items()}
            got = {name: json.loads(job.result()) for name, job in jobs.items()}
        after = release()
        if after == before:
            got["weather"] = {r.pop("d"): r for r in got["weather"]}
            got["gas"] = {r["m"]: r["v"] for r in got["gas"]}
            got["coverage"] = got["coverage"][0]
            return {"at": time.time(), "release": before, "body": json.dumps({"release": before, **got})}
        before = after  # a new release arrived while reading, so read it all again
    raise RuntimeError("the release changed three times while reading")


@app.get("/snapshot.json")
def snapshot():
    """Everything a page needs, in one reply and from one release. Looks for a new release every ten minutes."""
    global _held
    with _lock:
        if _held is None or time.time() - _held["at"] > CACHE_SECONDS:
            try:
                current = release()
                if _held and _held["release"] == current:
                    _held["at"] = time.time()
                else:
                    _held = read_snapshot(current)
            except Exception:
                log.exception("could not read gold")
                if _held is None:
                    raise HTTPException(503, "The gold tables could not be read. See the app logs.")
                _held["at"] = time.time() - CACHE_SECONDS + 60  # keep the older, complete release and try again in a minute
        return Response(_held["body"], media_type="application/json")


@app.get("/config.json")
def config():
    return {"genie": bool(os.environ.get("GENIE_SPACE_ID"))}


class Question(BaseModel):
    text: str = Field(min_length=3, max_length=300)


def live_release():
    """The release in gold right now, or None if it can't be read. An answer from Genie is worth showing without it."""
    try:
        return release()
    except Exception:
        log.exception("could not read the release ID")
        return None


@app.post("/ask")
def ask(q: Question):
    """Genie reads gold live, not the snapshot, so the reply says which release it used. It is only named if it was the
    same before and after Genie's query."""
    space = os.environ.get("GENIE_SPACE_ID")
    if not space:
        raise HTTPException(404, "Genie is not connected.")
    try:
        before = live_release()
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
        after = live_release()
        with _lock:
            if _held and after and after != _held["release"]:
                _held["at"] = 0  # a newer release is out, so the next page load fetches it
        return {"text": "\n".join(text or about) or "Genie had no answer to that.", "table": table, "release": after if after == before else None}
    except Exception:
        log.exception("Genie failed")
        raise HTTPException(502, "Genie could not answer. Try again in a moment.")


@app.get("/")
def home():
    return FileResponse(os.path.join(HERE, "static", "index.html"))


@app.get("/trader")
def trader():
    return FileResponse(os.path.join(HERE, "static", "trader.html"))
