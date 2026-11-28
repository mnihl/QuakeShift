"""Read earthquake results and profile history from PostgreSQL."""

import json
import os
from datetime import datetime, timezone
from typing import Literal

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest, start_http_server
from psycopg.errors import UndefinedTable
from psycopg.rows import dict_row
from pydantic import AwareDatetime

app = FastAPI(title="QuakeShift Results API")
REQUESTS = Counter("quakeshift_results_api_requests_total", "Results API requests", ("route", "status"))
DATA_ROUTES = {"/events", "/events/{event_id}", "/history/profiles"}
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


@app.middleware("http")
async def record_request(request: Request, call_next):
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


if __name__ == "__main__":
    start_http_server(int(os.environ.get("METRICS_PORT", "9100")))
    uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False)
