"""Read earthquake results, profile history, carbon reports, and serve the operator console."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException, Request as FastAPIRequest, Response
from fastapi.responses import HTMLResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest, start_http_server
from psycopg.errors import UndefinedTable
from psycopg.rows import dict_row
from pydantic import AwareDatetime

from results_api.report import build_carbon_report

app = FastAPI(title="QuakeShift Results API")
REQUESTS = Counter("quakeshift_results_api_requests_total", "Results API requests", ("route", "status"))
DATA_ROUTES = {"/events", "/events/{event_id}", "/history/profiles", "/report/carbon"}
INDEX_HTML = Path(__file__).resolve().parent / "static" / "index.html"
EVENT_COLUMNS = """
    id, first_pick_time, last_pick_time, station_count, stations,
    detected_by_profile, source, updated_by, pipeline_latency_s, created_at, updated_at
"""


def fetch_rows(query, parameters=()):
    dsn = os.environ.get("POSTGRES_DSN", "postgresql://quakeshift:quakeshift@localhost:5432/quakeshift")
    try:
        with psycopg.connect(dsn, row_factory=dict_row, connect_timeout=3) as connection:
            return connection.execute(query, parameters).fetchall()
    except (psycopg.OperationalError, UndefinedTable) as error:
        raise HTTPException(status_code=503, detail="Results database is unavailable") from error


def fetch_host_energy_kwh() -> float | None:
    prom_url = os.environ.get("PROMETHEUS_URL", "http://prometheus.quakeshift.svc:9090").rstrip("/")
    query = urlencode({"query": "quakeshift_host_energy_kwh_total"})
    try:
        with urlopen(f"{prom_url}/api/v1/query?{query}", timeout=2.0) as resp:
            results = json.loads(resp.read().decode("utf-8")).get("data", {}).get("result", [])
            if results:
                return float(results[0]["value"][1])
    except Exception:
        pass
    return None


def proxy_controller(method: str, path: str, body: bytes | None = None) -> dict:
    base = os.environ.get("CONTROLLER_URL", "http://carbon-controller.quakeshift.svc:8002").rstrip("/")
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    req = Request(f"{base}{path}", data=body if body else None, headers=headers, method=method)
    try:
        with urlopen(req, timeout=5.0) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        try:
            detail = json.loads(detail).get("detail", detail)
        except ValueError:
            pass
        raise HTTPException(status_code=error.code, detail=detail) from error
    except (URLError, TimeoutError, OSError) as error:
        raise HTTPException(status_code=502, detail=f"Carbon controller unavailable: {error}") from error


@app.middleware("http")
async def record_request(request: FastAPIRequest, call_next):
    response = await call_next(request)
    route = request.scope.get("route")
    if route and route.path in DATA_ROUTES:
        REQUESTS.labels(route.path, str(response.status_code)).inc()
        print(json.dumps({
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "service": "results-api",
            "route": route.path,
            "status": response.status_code,
            "profile": request.query_params.get("profile"),
            "event_id": request.path_params.get("event_id"),
        }), flush=True)
    return response


@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse(INDEX_HTML.read_text(encoding="utf-8"))


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready():
    fetch_rows("SELECT 1 FROM events, profile_changes LIMIT 0")
    return {"status": "ready"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/events")
def list_events(
    since: AwareDatetime | None = None,
    until: AwareDatetime | None = None,
    profile: Literal["eco", "balanced", "performance"] | None = None,
    source: Literal["live", "backfill"] | None = None,
):
    if since is not None and until is not None and since >= until:
        raise HTTPException(status_code=422, detail="since must be earlier than until")

    conditions = []
    parameters = []
    for column, value in (
        ("first_pick_time >=", since),
        ("first_pick_time <", until),
        ("detected_by_profile =", profile),
        ("source =", source),
    ):
        if value is not None:
            conditions.append(f"{column} %s")
            parameters.append(value)

    query = f"SELECT {EVENT_COLUMNS} FROM events"
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    return fetch_rows(query + " ORDER BY first_pick_time DESC, id DESC", parameters)


@app.get("/events/{event_id}")
def get_event(event_id: int):
    rows = fetch_rows(f"SELECT {EVENT_COLUMNS}, picks FROM events WHERE id = %s", (event_id,))
    if not rows:
        raise HTTPException(status_code=404, detail="Event not found")
    return rows[0]


@app.get("/history/profiles")
def profile_history():
    return fetch_rows("""
        SELECT id, changed_at, from_profile, to_profile, carbon_intensity, kafka_lag, replicas, reason
        FROM profile_changes ORDER BY changed_at DESC, id DESC
    """)


@app.get("/report/carbon")
def carbon_report():
    changes = fetch_rows(
        "SELECT changed_at, from_profile, to_profile, carbon_intensity, replicas FROM profile_changes ORDER BY changed_at ASC, id ASC"
    )
    events = fetch_rows("SELECT detected_by_profile, source, updated_by FROM events")
    backfills = fetch_rows("SELECT period_start, period_end, status FROM backfill_periods")
    return build_carbon_report(changes, events, backfills, measured_host_kwh=fetch_host_energy_kwh())


@app.get("/controller/status")
def controller_status():
    return proxy_controller("GET", "/status")


@app.post("/controller/override")
async def controller_set_override(request: FastAPIRequest):
    return proxy_controller("POST", "/override", await request.body())


@app.delete("/controller/override")
def controller_clear_override():
    return proxy_controller("DELETE", "/override")


@app.put("/controller/thresholds")
async def controller_update_thresholds(request: FastAPIRequest):
    return proxy_controller("PUT", "/thresholds", await request.body())


if __name__ == "__main__":
    start_http_server(int(os.environ.get("METRICS_PORT", "9100")))
    uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False)
