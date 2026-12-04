"""Read earthquake results, profile history, carbon reports, and serve the operator console."""

import json
import math
import os
import socket
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request as FastAPIRequest, Response
from fastapi.responses import HTMLResponse
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, Counter, generate_latest, start_http_server
from psycopg.errors import UndefinedTable
from psycopg.rows import dict_row
from pydantic import AwareDatetime

from results_api.report import ReplayMetrics, build_carbon_report, read_replay_results

app = FastAPI(title="QuakeShift Results API")
REQUESTS = Counter("quakeshift_results_api_requests_total", "Results API requests", ("route", "status"))
REGISTRY.register(ReplayMetrics())
DATA_ROUTES = {"/events", "/events/{event_id}", "/history/profiles", "/report/carbon", "/backfills"}
STATIC_DIR = Path(__file__).resolve().parent / "static"
INDEX_HTML = STATIC_DIR / "index.html"
GEO_CATALOG = STATIC_DIR / "geo_catalog.json"
EVENT_COLUMNS = """
    id, first_pick_time, last_pick_time, station_count, stations,
    detected_by_profile, source, updated_by, pipeline_latency_s, created_at, updated_at
"""
_SAMPLE_LOCK = threading.Lock()
_SAMPLE_BUFFER: deque[dict] = deque(maxlen=360)


def _iso_utc(dt: datetime | None = None) -> str:
    value = dt or datetime.now(timezone.utc)
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _classify_band(intensity: float | None, low_max: float = 150.0, high_min: float = 300.0) -> str | None:
    if intensity is None:
        return None
    if intensity < low_max:
        return "low"
    if intensity >= high_min:
        return "high"
    return "medium"


def _service_urls() -> dict[str, str]:
    return {
        "controller": os.environ.get("CONTROLLER_URL", "http://carbon-controller.quakeshift.svc:8002").rstrip("/"),
        "carbon_signal": os.environ.get("CARBON_SIGNAL_URL", "http://carbon-signal.quakeshift.svc:8001").rstrip("/"),
        "prometheus": os.environ.get("PROMETHEUS_URL", "http://prometheus.quakeshift.svc:9090").rstrip("/"),
        "grafana": os.environ.get("GRAFANA_URL", "http://grafana.quakeshift.svc:3000").rstrip("/"),
        "grafana_public": os.environ.get("GRAFANA_PUBLIC_URL", "http://localhost:3000/d/quakeshift").rstrip("/"),
        "ingestor": os.environ.get("INGESTOR_URL", "http://ingestor.quakeshift.svc:9100").rstrip("/"),
        "kafka_bootstrap": os.environ.get("KAFKA_BOOTSTRAP", "kafka.quakeshift.svc:9092"),
    }


def _http_json(method: str, url: str, body: bytes | None = None, timeout: float = 2.0) -> tuple[bool, int, dict | str]:
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = Request(url, data=body, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                return True, resp.status, json.loads(raw) if raw.strip() else {}
            except ValueError:
                return True, resp.status, raw
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        try:
            detail = json.loads(detail).get("detail", detail)
        except ValueError:
            pass
        return False, error.code, str(detail)
    except (URLError, TimeoutError, OSError) as error:
        return False, 502, str(error)


def _tcp_reachable(bootstrap: str, timeout: float = 1.5) -> bool:
    first = bootstrap.split(",")[0].strip()
    if ":" not in first:
        return False
    host, port_s = first.rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port_s)), timeout=timeout):
            return True
    except OSError:
        return False


def _prom_query(expr: str, timeout: float = 2.0) -> list[dict] | None:
    prom_url = _service_urls()["prometheus"]
    query = urlencode({"query": expr})
    ok, _, payload = _http_json("GET", f"{prom_url}/api/v1/query?{query}", timeout=timeout)
    if ok and isinstance(payload, dict) and payload.get("status") == "success":
        return payload.get("data", {}).get("result", [])
    return None


def _prom_query_range(expr: str, start_ts: float, end_ts: float, step_s: int = 15, timeout: float = 2.5) -> list[dict] | None:
    prom_url = _service_urls()["prometheus"]
    query = urlencode({"query": expr, "start": f"{start_ts:.0f}", "end": f"{end_ts:.0f}", "step": f"{step_s}s"})
    ok, _, payload = _http_json("GET", f"{prom_url}/api/v1/query_range?{query}", timeout=timeout)
    if ok and isinstance(payload, dict) and payload.get("status") == "success":
        return payload.get("data", {}).get("result", [])
    return None


def _prom_scalar(expr: str, timeout: float = 2.0) -> float | None:
    results = _prom_query(expr, timeout=timeout)
    if not results:
        return None
    try:
        val = float(results[0]["value"][1])
        return val if math.isfinite(val) else None
    except (KeyError, ValueError, TypeError, IndexError):
        return None


def _record_live_sample(intensity: float | None, profile: str | None) -> None:
    if intensity is None:
        return
    now_iso = _iso_utc()
    with _SAMPLE_LOCK:
        if _SAMPLE_BUFFER and _SAMPLE_BUFFER[-1]["timestamp"] == now_iso:
            _SAMPLE_BUFFER[-1].update(intensity_gco2_kwh=round(float(intensity), 1), profile=profile)
        else:
            _SAMPLE_BUFFER.append({
                "timestamp": now_iso,
                "intensity_gco2_kwh": round(float(intensity), 1),
                "profile": profile,
            })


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
    req = Request(f"{base}{path}", data=body or None, headers=headers, method=method)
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
    return HTMLResponse(
        INDEX_HTML.read_text(encoding="utf-8"),
        headers={"Cache-Control": "no-store"},
    )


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


@app.get("/geo")
def geo_catalog():
    return json.loads(GEO_CATALOG.read_text(encoding="utf-8"))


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


@app.get("/backfills")
def list_backfills():
    return fetch_rows("""
        SELECT id, period_start, period_end, retention_deadline, status,
               scheduled_for, job_name, events_added, events_updated,
               created_at, updated_at
        FROM backfill_periods
        ORDER BY CASE status
            WHEN 'running' THEN 0
            WHEN 'scheduled' THEN 1
            WHEN 'pending' THEN 2
            WHEN 'done' THEN 3
            ELSE 4
        END, id DESC
    """)


@app.get("/report/carbon")
def carbon_report():
    events = fetch_rows("SELECT detected_by_profile, source, updated_by FROM events")
    backfills = fetch_rows("SELECT status FROM backfill_periods")
    return build_carbon_report(events, backfills, read_replay_results(), measured_host_kwh=fetch_host_energy_kwh())


@app.get("/system/status")
def system_status():
    urls = _service_urls()

    def probe_db():
        try:
            row = fetch_rows("""
                SELECT
                    (SELECT COUNT(*) FROM events) AS events_count,
                    (SELECT MAX(updated_at) FROM events) AS last_event_at,
                    (SELECT COUNT(*) FROM backfill_periods WHERE status IN ('pending', 'scheduled', 'running')) AS active_backfills,
                    (SELECT COUNT(*) FROM backfill_periods) AS total_backfills,
                    (SELECT COUNT(*) FROM association_picks WHERE received_at >= NOW() - INTERVAL '90 seconds') AS recent_pending_picks
            """)[0]
            return True, row
        except HTTPException:
            return False, None

    def probe_prom():
        up = _prom_query("up", timeout=1.8)
        if up is None:
            return False, {}
        metrics = {
            "up": up,
            "windows_total": _prom_scalar("sum(quakeshift_windows_ingested_total)", timeout=1.5),
            "windows_recent": _prom_scalar("sum(increase(quakeshift_windows_ingested_total[1m]))", timeout=1.5),
            "picks_total": _prom_scalar("sum(quakeshift_picks_total)", timeout=1.5),
            "picks_recent": _prom_scalar("sum(increase(quakeshift_picks_total[1m]))", timeout=1.5),
            "events_total": _prom_scalar("sum(quakeshift_events_total)", timeout=1.5),
            "events_recent": _prom_scalar("sum(increase(quakeshift_events_total[1m]))", timeout=1.5),
            "waveforms_offset": _prom_scalar('sum(kafka_topic_partition_current_offset{topic="waveforms"})', timeout=1.5),
            "waveforms_recent": _prom_scalar('sum(increase(kafka_topic_partition_current_offset{topic="waveforms"}[1m]))', timeout=1.5),
            "picks_offset": _prom_scalar('sum(kafka_topic_partition_current_offset{topic="picks"})', timeout=1.5),
            "picks_offset_recent": _prom_scalar('sum(increase(kafka_topic_partition_current_offset{topic="picks"}[1m]))', timeout=1.5),
            "kafka_lag": _prom_scalar('sum(kafka_consumergroup_lag{consumergroup="live-pickers",topic="waveforms"})', timeout=1.5),
            "kafka_brokers": _prom_scalar("kafka_brokers", timeout=1.5),
            "active_profiles": _prom_query("max by (profile) (quakeshift_active_profile)", timeout=1.5) or [],
        }
        return True, metrics

    with ThreadPoolExecutor(max_workers=7) as pool:
        f_db = pool.submit(probe_db)
        f_ctrl = pool.submit(_http_json, "GET", f"{urls['controller']}/status", None, 2.0)
        f_sig = pool.submit(_http_json, "GET", f"{urls['carbon_signal']}/intensity", None, 2.0)
        f_prom = pool.submit(probe_prom)
        f_graf = pool.submit(_http_json, "GET", f"{urls['grafana']}/api/health", None, 1.8)
        f_ing = pool.submit(_http_json, "GET", f"{urls['ingestor']}/status", None, 1.5)
        f_kafka = pool.submit(_tcp_reachable, urls["kafka_bootstrap"], 1.5)

        db_ok, db_info = f_db.result()
        ctrl_ok, _, ctrl_data = f_ctrl.result()
        sig_ok, _, sig_data = f_sig.result()
        prom_ok, prom_data = f_prom.result()
        graf_ok, _, _ = f_graf.result()
        ing_ok, _, ing_data = f_ing.result()
        kafka_tcp_ok = f_kafka.result()

    ctrl = ctrl_data if (ctrl_ok and isinstance(ctrl_data, dict)) else None
    sig = sig_data if (sig_ok and isinstance(sig_data, dict)) else None
    ing = ing_data if (ing_ok and isinstance(ing_data, dict)) else None

    # Identify live pods from Prometheus `up` vector
    up_pods: dict[str, int] = {}
    picker_pods: dict[str, int] = {}
    if prom_ok:
        for item in prom_data.get("up", []):
            metric = item.get("metric", {})
            if str(item.get("value", [0, "0"])[1]) != "1":
                continue
            pod = metric.get("pod", "")
            app_label = metric.get("app", "")
            for prefix in ("ingestor", "associator", "kafka-exporter", "carbon-signal", "carbon-controller", "results-api"):
                if pod.startswith(f"{prefix}-") or app_label == prefix:
                    up_pods[prefix] = up_pods.get(prefix, 0) + 1
            for prof in ("eco", "balanced", "performance"):
                if pod.startswith(f"picker-{prof}-") or app_label == f"picker-{prof}":
                    picker_pods[prof] = picker_pods.get(prof, 0) + 1

    # Resolve active picker profile and replicas from controller -> Prometheus -> pod discovery
    active_profile = ctrl.get("profile") if ctrl else None
    replicas = ctrl.get("replicas") if ctrl else None
    if active_profile is None and prom_ok:
        for row in prom_data.get("active_profiles", []):
            if float(row.get("value", [0, "0"])[1]) >= 0.5:
                active_profile = row.get("metric", {}).get("profile")
                break
    if active_profile is None and picker_pods:
        active_profile = next(iter(picker_pods))
    if replicas is None and active_profile:
        replicas = picker_pods.get(active_profile, 0)

    thresholds = (ctrl or {}).get("thresholds") or {"low_max_gco2_kwh": 150.0, "high_min_gco2_kwh": 300.0, "cooldown_seconds": 180}
    intensity = None
    if sig and sig.get("intensity_gco2_kwh") is not None:
        intensity = float(sig["intensity_gco2_kwh"])
    elif ctrl and ctrl.get("latest_intensity_gco2_kwh") is not None:
        intensity = float(ctrl["latest_intensity_gco2_kwh"])
    band = _classify_band(intensity, thresholds["low_max_gco2_kwh"], thresholds["high_min_gco2_kwh"])

    _record_live_sample(intensity, active_profile)

    kafka_brokers = prom_data.get("kafka_brokers") if prom_ok else None
    kafka_reachable = bool(kafka_tcp_ok or (kafka_brokers is not None and kafka_brokers > 0) or up_pods.get("kafka-exporter", 0) > 0)
    ingestor_reachable = bool(ing_ok or up_pods.get("ingestor", 0) > 0)
    picker_ready_count = sum(picker_pods.values())
    picker_reachable = bool(picker_ready_count > 0 or (ctrl is not None and (ctrl.get("replicas") or 0) > 0))
    associator_reachable = bool(up_pods.get("associator", 0) > 0)

    kafka_lag = ctrl.get("kafka_lag") if ctrl is not None else (
        int(round(prom_data["kafka_lag"])) if prom_ok and prom_data.get("kafka_lag") is not None else None
    )

    now_utc = datetime.now(timezone.utc)
    last_event_at = db_info["last_event_at"] if db_info else None
    db_recent = bool(
        db_info and (
            (db_info["recent_pending_picks"] or 0) > 0
            or (last_event_at is not None and (now_utc - last_event_at).total_seconds() <= 90)
        )
    )

    win_recent = (prom_data.get("windows_recent") or 0) if prom_ok else 0
    wf_recent = (prom_data.get("waveforms_recent") or 0) if prom_ok else 0
    pk_recent = (prom_data.get("picks_recent") or 0) if prom_ok else 0
    pk_off_recent = (prom_data.get("picks_offset_recent") or 0) if prom_ok else 0
    ev_recent = (prom_data.get("events_recent") or 0) if prom_ok else 0

    ingestor_flowing = bool((ing and ing.get("running")) or win_recent > 0.1 or wf_recent > 0.1)
    kafka_flowing = bool(ingestor_flowing or pk_off_recent > 0.1 or (kafka_lag is not None and kafka_lag > 0))
    picker_flowing = bool(pk_recent > 0.1 or pk_off_recent > 0.1 or (kafka_lag is not None and kafka_lag > 0))
    associator_flowing = bool(ev_recent > 0.1 or pk_off_recent > 0.1 or db_recent)
    db_flowing = bool(db_recent or ev_recent > 0.1)

    return {
        "timestamp": _iso_utc(now_utc),
        "grafana_url": urls["grafana_public"],
        "services": {
            "results-api": {"reachable": True, "detail": "ready" if db_ok else "degraded (DB down)"},
            "postgres": {"reachable": db_ok, "detail": f"{db_info['events_count']} events" if db_ok else "unreachable"},
            "kafka": {"reachable": kafka_reachable, "detail": "broker online" if kafka_reachable else "unreachable"},
            "ingestor": {
                "reachable": ingestor_reachable,
                "detail": f"streaming {ing['clip']}" if (ing and ing.get("running")) else ("ready" if ingestor_reachable else "not deployed / unreachable"),
            },
            "picker": {
                "reachable": picker_reachable,
                "detail": f"picker-{active_profile} ({picker_ready_count or replicas or 1} pod)" if (picker_reachable and active_profile) else "no active picker",
            },
            "associator": {"reachable": associator_reachable, "detail": "online" if associator_reachable else "unreachable"},
            "carbon-signal": {
                "reachable": sig_ok,
                "detail": f"{sig.get('source', 'scenario')} ({sig.get('zone', 'AT')})" if sig else "unreachable",
            },
            "carbon-controller": {
                "reachable": ctrl is not None,
                "detail": f"{ctrl['profile']} ×{ctrl['replicas']}" if ctrl else "unreachable",
            },
            "prometheus": {"reachable": prom_ok, "detail": "scraping" if prom_ok else "unreachable"},
            "grafana": {"reachable": graf_ok, "detail": "online" if graf_ok else "unreachable"},
        },
        "grid": {
            "intensity_gco2_kwh": intensity,
            "band": band,
            "source": (sig or {}).get("source") or ("controller" if ctrl else None),
            "zone": (sig or {}).get("zone"),
            "timestamp": (sig or {}).get("timestamp") or _iso_utc(now_utc),
        },
        "controller": ctrl,
        "thresholds": thresholds,
        "pipeline": {
            "active_profile": active_profile,
            "replicas": replicas,
            "kafka_lag": kafka_lag,
            "flowing": bool(ingestor_flowing or kafka_flowing or picker_flowing or associator_flowing or db_flowing),
            "stages": {
                "ingestor": {
                    "reachable": ingestor_reachable,
                    "flowing": ingestor_flowing,
                    "windows_total": int(round(prom_data["windows_total"])) if prom_ok and prom_data.get("windows_total") is not None else (ing.get("windows_sent") if ing else None),
                    "recent_windows": round(win_recent, 1) if prom_ok else None,
                    "clip": ing.get("clip") if ing else None,
                    "running": bool(ing and ing.get("running")),
                },
                "kafka": {
                    "reachable": kafka_reachable,
                    "flowing": kafka_flowing,
                    "waveforms_offset": int(round(prom_data["waveforms_offset"])) if prom_ok and prom_data.get("waveforms_offset") is not None else None,
                    "picks_offset": int(round(prom_data["picks_offset"])) if prom_ok and prom_data.get("picks_offset") is not None else None,
                    "lag": kafka_lag,
                },
                "picker": {
                    "reachable": picker_reachable,
                    "flowing": picker_flowing,
                    "profile": active_profile,
                    "replicas": replicas,
                    "picks_total": int(round(prom_data["picks_total"])) if prom_ok and prom_data.get("picks_total") is not None else None,
                    "recent_picks": round(pk_recent, 1) if prom_ok else None,
                    "pods_by_profile": picker_pods,
                },
                "associator": {
                    "reachable": associator_reachable,
                    "flowing": associator_flowing,
                    "events_total": int(round(prom_data["events_total"])) if prom_ok and prom_data.get("events_total") is not None else None,
                    "recent_events": round(ev_recent, 1) if prom_ok else None,
                    "pending_picks": int(db_info["recent_pending_picks"]) if db_info else None,
                },
                "database": {
                    "reachable": db_ok,
                    "flowing": db_flowing,
                    "events_count": int(db_info["events_count"]) if db_info else None,
                    "active_backfills": int(db_info["active_backfills"]) if db_info else None,
                    "total_backfills": int(db_info["total_backfills"]) if db_info else None,
                    "last_event_at": _iso_utc(last_event_at) if last_event_at else None,
                },
            },
        },
    }


@app.get("/carbon/timeline")
def carbon_timeline(minutes: int = Query(default=30, ge=5, le=240)):
    urls = _service_urls()
    end_ts = time.time()
    start_ts = end_ts - minutes * 60
    step_s = max(10, int(minutes * 60 / 120))

    def load_switches():
        try:
            rows = fetch_rows("""
                SELECT id, changed_at, from_profile, to_profile, carbon_intensity, kafka_lag, replicas, reason
                FROM profile_changes ORDER BY changed_at ASC, id ASC
            """)
            return True, [
                {
                    **row,
                    "changed_at": _iso_utc(row["changed_at"]) if isinstance(row["changed_at"], datetime) else row["changed_at"],
                }
                for row in rows
            ]
        except HTTPException:
            return False, []

    with ThreadPoolExecutor(max_workers=6) as pool:
        f_switches = pool.submit(load_switches)
        f_ctrl = pool.submit(_http_json, "GET", f"{urls['controller']}/status", None, 2.0)
        f_sig = pool.submit(_http_json, "GET", f"{urls['carbon_signal']}/intensity", None, 2.0)
        f_fcst = pool.submit(_http_json, "GET", f"{urls['carbon_signal']}/forecast?hours=6", None, 2.0)
        f_int_range = pool.submit(_prom_query_range, "max(quakeshift_carbon_intensity_gco2_kwh)", start_ts, end_ts, step_s, 2.5)
        f_prof_range = pool.submit(_prom_query_range, "max by (profile) (quakeshift_active_profile)", start_ts, end_ts, step_s, 2.5)

        db_ok, switches = f_switches.result()
        ctrl_ok, _, ctrl_data = f_ctrl.result()
        sig_ok, _, sig_data = f_sig.result()
        fcst_ok, _, fcst_data = f_fcst.result()
        int_range = f_int_range.result()
        prof_range = f_prof_range.result()

    ctrl = ctrl_data if (ctrl_ok and isinstance(ctrl_data, dict)) else None
    sig = sig_data if (sig_ok and isinstance(sig_data, dict)) else None
    forecast_points = fcst_data.get("points", []) if (fcst_ok and isinstance(fcst_data, dict)) else []
    thresholds = (ctrl or {}).get("thresholds") or {"low_max_gco2_kwh": 150.0, "high_min_gco2_kwh": 300.0, "cooldown_seconds": 180}

    # Build active-profile lookup by timestamp from Prometheus range query
    prof_by_ts: dict[int, str] = {}
    if prof_range:
        for series in prof_range:
            prof = series.get("metric", {}).get("profile")
            if not prof:
                continue
            for ts_raw, val_raw in series.get("values", []):
                try:
                    if float(val_raw) >= 0.5:
                        prof_by_ts[int(float(ts_raw))] = prof
                except (ValueError, TypeError):
                    continue

    def infer_profile_at(ts_epoch: float) -> str | None:
        if prof_by_ts:
            nearest = min(prof_by_ts, key=lambda k: abs(k - ts_epoch))
            if abs(nearest - ts_epoch) <= step_s * 2:
                return prof_by_ts[nearest]
        inferred = None
        for sw in switches:
            sw_ts = datetime.fromisoformat(sw["changed_at"]).timestamp()
            if sw_ts <= ts_epoch:
                inferred = sw["to_profile"]
            else:
                if inferred is None and sw.get("from_profile"):
                    inferred = sw["from_profile"]
                break
        return inferred or (ctrl.get("profile") if ctrl else None)

    series: list[dict] = []
    prom_ok = int_range is not None
    if int_range:
        for ts_raw, val_raw in int_range[0].get("values", []):
            try:
                ts_f = float(ts_raw)
                val_f = float(val_raw)
                if not math.isfinite(val_f):
                    continue
                series.append({
                    "timestamp": _iso_utc(datetime.fromtimestamp(ts_f, tz=timezone.utc)),
                    "intensity_gco2_kwh": round(val_f, 1),
                    "profile": infer_profile_at(ts_f),
                })
            except (ValueError, TypeError):
                continue

    # Merge in-memory buffer and switch intensities when Prometheus has no/sparse samples
    if not series:
        merged: dict[str, dict] = {}
        for sw in switches:
            merged[sw["changed_at"]] = {
                "timestamp": sw["changed_at"],
                "intensity_gco2_kwh": round(float(sw["carbon_intensity"]), 1),
                "profile": sw["to_profile"],
            }
        with _SAMPLE_LOCK:
            for item in _SAMPLE_BUFFER:
                merged[item["timestamp"]] = dict(item)
        series = [merged[k] for k in sorted(merged)]

    # Append live point so the right edge always matches the top bar
    live_intensity = None
    if sig and sig.get("intensity_gco2_kwh") is not None:
        live_intensity = round(float(sig["intensity_gco2_kwh"]), 1)
    elif ctrl and ctrl.get("latest_intensity_gco2_kwh") is not None:
        live_intensity = round(float(ctrl["latest_intensity_gco2_kwh"]), 1)

    live_profile = ctrl.get("profile") if ctrl else infer_profile_at(end_ts)
    if live_intensity is not None:
        _record_live_sample(live_intensity, live_profile)
        now_iso = _iso_utc()
        if not series or series[-1]["timestamp"] != now_iso:
            series.append({
                "timestamp": now_iso,
                "intensity_gco2_kwh": live_intensity,
                "profile": live_profile,
            })

    return {
        "generated_at": _iso_utc(),
        "minutes": minutes,
        "thresholds": thresholds,
        "current": {
            "intensity_gco2_kwh": live_intensity,
            "band": _classify_band(live_intensity, thresholds["low_max_gco2_kwh"], thresholds["high_min_gco2_kwh"]),
            "profile": live_profile,
            "source": (sig or {}).get("source"),
            "zone": (sig or {}).get("zone"),
        },
        "series": series,
        "forecast": forecast_points[:12],
        "switches": switches,
        "availability": {
            "prometheus": prom_ok,
            "carbon_signal": sig_ok,
            "carbon_controller": ctrl is not None,
            "database": db_ok,
        },
    }


@app.get("/demo/state")
def demo_state():
    urls = _service_urls()
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_sig = pool.submit(_http_json, "GET", f"{urls['carbon_signal']}/scenario", None, 2.0)
        f_ing = pool.submit(_http_json, "GET", f"{urls['ingestor']}/status", None, 2.0)
        sig_ok, sig_code, sig_data = f_sig.result()
        ing_ok, ing_code, ing_data = f_ing.result()
    # Picks since the replay started: pending ones expire after 5 minutes, so also read those kept in saved events.
    started_at = ing_data.get("started_at") if ing_ok and isinstance(ing_data, dict) else None
    try:
        picks = fetch_rows("""
            SELECT DISTINCT station, phase, pick_time, probability FROM (
                SELECT payload->>'station' AS station, payload->>'phase' AS phase,
                       payload->>'pick_time' AS pick_time, (payload->>'probability')::float AS probability
                FROM association_picks WHERE source = 'live' AND received_at >= %(start)s
                UNION ALL
                SELECT p->>'station', p->>'phase', p->>'pick_time', (p->>'probability')::float
                FROM events, jsonb_array_elements(picks) AS p WHERE source = 'live' AND created_at >= %(start)s
            ) AS recent ORDER BY pick_time""", {"start": started_at}) if started_at else []
    except HTTPException:
        picks = []

    return {
        "picks": picks,
        "signal": {"available": True, **sig_data} if (sig_ok and isinstance(sig_data, dict)) else {
            "available": False,
            "detail": f"Scenario control unavailable ({sig_code}: {sig_data})",
        },
        "ingestor": {"available": True, **ing_data} if (ing_ok and isinstance(ing_data, dict)) else {
            "available": False,
            "detail": f"Ingestor control unavailable ({ing_code}: {ing_data})",
        },
    }


@app.post("/demo/signal")
async def demo_control_signal(request: FastAPIRequest):
    urls = _service_urls()
    body = await request.body()
    ok, code, payload = _http_json("POST", f"{urls['carbon_signal']}/scenario", body=body, timeout=4.0)
    if not ok:
        raise HTTPException(status_code=code if 400 <= code < 600 else 502, detail=f"Carbon signal error: {payload}")
    # Immediately wake the controller so profile switch happens live without waiting 30s
    ctrl_ok, _, ctrl_payload = _http_json("POST", f"{urls['controller']}/reconcile", body=b"{}", timeout=3.0)
    return {
        "signal": payload,
        "reconcile_triggered": ctrl_ok,
        "controller": ctrl_payload if ctrl_ok and isinstance(ctrl_payload, dict) else None,
    }


@app.post("/demo/replay")
async def demo_trigger_replay(request: FastAPIRequest):
    urls = _service_urls()
    body = await request.body()
    ok, code, payload = _http_json("POST", f"{urls['ingestor']}/replay", body=body or b"{}", timeout=4.0)
    if not ok:
        raise HTTPException(status_code=code if 400 <= code < 600 else 502, detail=f"Ingestor error: {payload}")
    return payload


@app.post("/demo/clear-events")
def demo_clear_events():
    dsn = os.environ.get("POSTGRES_DSN", "postgresql://quakeshift:quakeshift@localhost:5432/quakeshift")
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=3) as connection:
            deleted = connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            connection.execute("TRUNCATE TABLE events, association_picks RESTART IDENTITY")
    except (psycopg.OperationalError, UndefinedTable) as error:
        raise HTTPException(status_code=503, detail="Results database is unavailable") from error
    _http_json("POST", f"{_service_urls()['controller']}/reconcile", body=b"{}", timeout=3.0)
    return {"cleared_events": int(deleted)}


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
