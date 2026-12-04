"""Carbon-aware controller: switches picker profiles, scales on lag, boosts on aftershocks, schedules backfill."""

import json
import os
import threading
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Literal
from urllib.parse import urlencode
from urllib.request import urlopen

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest, start_http_server
from psycopg.errors import UndefinedTable
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from carbon_controller.k8s import K8sClient
from carbon_controller.policy import (
    PROFILES,
    OverrideState,
    Thresholds,
    choose_backfill_schedule,
    choose_profile_and_replicas,
)

RETENTION_DAYS = 7
MIN_BACKFILL_PERIOD = timedelta(seconds=10)  # One ingestor window step.
ACTIVE_PROFILE = Gauge("quakeshift_active_profile", "Active picker profile (1=active, 0=inactive).", ("profile",))
PICKER_REPLICAS = Gauge("quakeshift_picker_replicas", "Current desired picker replicas.", ("profile",))
PROFILE_SWITCHES = Counter(
    "quakeshift_profile_switches_total", "Picker profile switch attempts by outcome.", ("from_profile", "to_profile", "outcome"),
)
app = FastAPI(title="QuakeShift Carbon Controller")


def _iso_utc(dt: datetime | None) -> str | None:
    return None if dt is None else dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _log(profile: str, reason: str, **fields) -> None:
    record = {"timestamp": _iso_utc(datetime.now(timezone.utc)), "service": "carbon-controller", "profile": profile, "reason": reason, **fields}
    print(json.dumps(record, separators=(",", ":")), flush=True)


def _fetch_json(url: str, timeout: float = 5.0) -> dict:
    with urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


class OverrideRequest(BaseModel):
    profile: Literal["eco", "balanced", "performance"]
    duration_minutes: int = Field(default=30, ge=1, le=1440)
    reason: str = Field(default="operator override", min_length=1, max_length=200)


class ThresholdsRequest(BaseModel):
    low_max_gco2_kwh: float = Field(gt=0)
    high_min_gco2_kwh: float = Field(gt=0)
    cooldown_seconds: int = Field(ge=0, le=3600)


class Controller:
    """Reconciles carbon intensity, Kafka lag, aftershock boosts, picker Deployments, and backfill Jobs."""

    def __init__(self, k8s: K8sClient | None = None, dsn: str | None = None):
        self.k8s = k8s or K8sClient()
        self.dsn = dsn or os.environ.get("POSTGRES_DSN", "postgresql://quakeshift:quakeshift@localhost:5432/quakeshift")
        self.carbon_url = os.environ.get("CARBON_SIGNAL_URL", "http://carbon-signal.quakeshift.svc:8001").rstrip("/")
        self.prom_url = os.environ.get("PROMETHEUS_URL", "http://prometheus.quakeshift.svc:9090").rstrip("/")
        self.switch_timeout_s = float(os.environ.get("SWITCH_READY_TIMEOUT_SECONDS", "90"))
        self.thresholds = Thresholds(
            low_max_gco2_kwh=float(os.environ.get("LOW_MAX_GCO2_KWH", "150")),
            high_min_gco2_kwh=float(os.environ.get("HIGH_MIN_GCO2_KWH", "300")),
            cooldown_seconds=int(os.environ.get("COOLDOWN_SECONDS", "180")),
            max_replicas=int(os.environ.get("MAX_PICKER_REPLICAS", "3")),
        )
        self.lock = threading.Lock()
        self.current_profile = os.environ.get("INITIAL_PROFILE", "balanced")
        self.current_replicas = 1
        self.last_switch_at: datetime | None = None
        self.override: OverrideState | None = None
        self.aftershock_active = False
        self.latest_intensity: float | None = None
        self.latest_lag = 0
        self.high_lag_ticks = 0
        self.eco_started_at: datetime | None = None
        self._set_profile_gauge(self.current_profile)

    def _set_profile_gauge(self, active: str, replicas: int | None = None) -> None:
        count = self.current_replicas if replicas is None else replicas
        for p in PROFILES:
            ACTIVE_PROFILE.labels(p).set(1.0 if p == active else 0.0)
            PICKER_REPLICAS.labels(p).set(float(count if p == active else 0))

    def _connect(self):
        return psycopg.connect(self.dsn, autocommit=True, row_factory=dict_row, connect_timeout=3)

    def sync_active_from_k8s(self) -> None:
        for profile in PROFILES:
            try:
                desired, ready = self.k8s.get_deployment_status(f"picker-{profile}")
                if desired > 0 or ready > 0:
                    with self.lock:
                        self.current_profile = profile
                        self.current_replicas = max(1, desired)
                        if profile == "eco" and self.eco_started_at is None:
                            self.eco_started_at = datetime.now(timezone.utc)
                    self._set_profile_gauge(profile)
                    return
            except Exception:
                continue

    def query_kafka_lag(self) -> int:
        query = urlencode({"query": 'sum(kafka_consumergroup_lag{consumergroup="live-pickers",topic="waveforms"})'})
        try:
            results = _fetch_json(f"{self.prom_url}/api/v1/query?{query}", timeout=3.0).get("data", {}).get("result", [])
            if results:
                return max(0, int(float(results[0]["value"][1])))
        except Exception:
            pass
        return 0

    def _record_profile_change(self, conn, from_p: str | None, to_p: str, intensity: float, lag: int, replicas: int, reason: str) -> None:
        conn.execute(
            "INSERT INTO profile_changes (from_profile, to_profile, carbon_intensity, kafka_lag, replicas, reason) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (from_p, to_p, intensity, lag, replicas, reason),
        )

    def switch_profile(self, to_profile: str, replicas: int, intensity: float, lag: int, reason: str, now: datetime, conn) -> bool:
        from_profile = self.current_profile
        target_dep, old_dep = f"picker-{to_profile}", f"picker-{from_profile}"
        self.k8s.scale_deployment(target_dep, replicas)
        if not self.k8s.wait_deployment_ready(target_dep, replicas, timeout_s=self.switch_timeout_s):
            self.k8s.scale_deployment(target_dep, 0)
            PROFILE_SWITCHES.labels(from_profile, to_profile, "failed").inc()
            _log(from_profile, "switch_rollback", target=to_profile, replicas=replicas)
            return False

        self.k8s.scale_deployment(old_dep, 0)
        if from_profile == "eco" and self.eco_started_at is not None:
            if now - self.eco_started_at >= MIN_BACKFILL_PERIOD:
                conn.execute(
                    "INSERT INTO backfill_periods (period_start, period_end, retention_deadline, status) VALUES (%s, %s, %s, 'pending')",
                    (self.eco_started_at, now, self.eco_started_at + timedelta(days=RETENTION_DAYS)),
                )
            self.eco_started_at = None
        if to_profile == "eco":
            self.eco_started_at = now

        with self.lock:
            self.current_profile, self.current_replicas, self.last_switch_at = to_profile, replicas, now
        self._set_profile_gauge(to_profile, replicas)
        PROFILE_SWITCHES.labels(from_profile, to_profile, "succeeded").inc()
        self._record_profile_change(conn, from_profile, to_profile, intensity, lag, replicas, reason)
        _log(to_profile, reason, from_profile=from_profile, replicas=replicas, intensity=intensity, lag=lag)
        return True

    def reconcile_backfill(self, conn, forecast_points: list[dict], intensity: float, lag: int, now: datetime) -> None:
        conn.execute(
            "UPDATE backfill_periods SET status = 'expired', updated_at = NOW() "
            "WHERE status IN ('pending', 'scheduled') AND retention_deadline <= %s",
            (now,),
        )

        running = conn.execute("SELECT * FROM backfill_periods WHERE status = 'running' ORDER BY id LIMIT 1").fetchone()
        if running:
            job_state = self.k8s.get_job_status(running["job_name"])
            if job_state == "succeeded":
                counts = conn.execute(
                    "SELECT COUNT(*) FILTER (WHERE source = 'backfill') AS added, "
                    "COUNT(*) FILTER (WHERE source = 'live' AND updated_by = 'backfill') AS updated "
                    "FROM events WHERE picks @> %s::jsonb",
                    (json.dumps([{"backfill_period_id": running["id"]}]),),
                ).fetchone()
                conn.execute(
                    "UPDATE backfill_periods SET status = 'done', events_added = %s, events_updated = %s, updated_at = NOW() WHERE id = %s",
                    (counts["added"], counts["updated"], running["id"]),
                )
                _log("performance", "backfill_done", job=running["job_name"], period_id=running["id"])
            elif job_state in ("failed", "missing"):
                next_status = "failed" if job_state == "failed" else "expired" if running["retention_deadline"] <= now else "pending"
                conn.execute("UPDATE backfill_periods SET status = %s, updated_at = NOW() WHERE id = %s", (next_status, running["id"]))
                _log("performance", f"backfill_{job_state}", job=running["job_name"], period_id=running["id"])
            return

        pending = conn.execute(
            "SELECT * FROM backfill_periods WHERE status = 'pending' ORDER BY retention_deadline ASC, id ASC LIMIT 1"
        ).fetchone()
        if pending:
            slot = choose_backfill_schedule(
                forecast_points, pending["retention_deadline"], low_max_gco2_kwh=self.thresholds.low_max_gco2_kwh, now=now,
            )
            if slot is not None:
                conn.execute(
                    "UPDATE backfill_periods SET status = 'scheduled', scheduled_for = %s, updated_at = NOW() WHERE id = %s",
                    (slot, pending["id"]),
                )
                _log("performance", "backfill_scheduled", period_id=pending["id"], scheduled_for=_iso_utc(slot))

        if lag >= self.thresholds.lag_scale_up:
            return
        due = conn.execute(
            "SELECT * FROM backfill_periods WHERE (status = 'scheduled' AND scheduled_for <= %s) "
            "OR (%s AND status IN ('pending', 'scheduled')) ORDER BY retention_deadline ASC, id ASC LIMIT 1",
            (now, intensity < self.thresholds.low_max_gco2_kwh),
        ).fetchone()
        if due:
            job_name = self.k8s.create_backfill_job(due["id"], _iso_utc(due["period_start"]), _iso_utc(due["period_end"]))
            conn.execute(
                "UPDATE backfill_periods SET status = 'running', job_name = %s, updated_at = NOW() WHERE id = %s",
                (job_name, due["id"]),
            )
            _log("performance", "backfill_started", period_id=due["id"], job=job_name)

    def reconcile_once(self, now: datetime | None = None) -> dict:
        now = now or datetime.now(timezone.utc)
        with self.lock:
            if self.override is not None and now >= self.override.expires_at:
                _log(self.current_profile, "override_expired", previous=self.override.profile)
                self.override = None
            override = self.override
            thresholds = replace(self.thresholds)
            current_profile, current_replicas, last_switch_at = self.current_profile, self.current_replicas, self.last_switch_at

        intensity = float(_fetch_json(f"{self.carbon_url}/intensity")["intensity_gco2_kwh"])
        forecast_points = _fetch_json(f"{self.carbon_url}/forecast?hours=24").get("points", [])
        lag = self.query_kafka_lag()
        high_lag_ticks = self.high_lag_ticks + 1 if lag >= thresholds.lag_scale_up else 0
        with self.lock:
            self.latest_intensity, self.latest_lag, self.high_lag_ticks = intensity, lag, high_lag_ticks

        with self._connect() as conn:
            aftershock_active = conn.execute(
                "SELECT 1 FROM events WHERE created_at >= NOW() - INTERVAL '10 minutes' AND source = 'live' LIMIT 1"
            ).fetchone() is not None
            with self.lock:
                self.aftershock_active = aftershock_active
            decision = choose_profile_and_replicas(
                current_profile,
                current_replicas,
                intensity,
                lag,
                thresholds=thresholds,
                now=now,
                last_switch_at=last_switch_at,
                override=override,
                aftershock_active=aftershock_active,
                sustained_high_lag=high_lag_ticks >= 2,
            )

            if decision.profile != current_profile:
                self.switch_profile(decision.profile, decision.replicas, intensity, lag, decision.reason, now, conn)
            elif decision.replicas != current_replicas:
                self.k8s.scale_deployment(f"picker-{current_profile}", decision.replicas)
                with self.lock:
                    self.current_replicas = decision.replicas
                self._set_profile_gauge(current_profile, decision.replicas)
                self._record_profile_change(conn, current_profile, current_profile, intensity, lag, decision.replicas, decision.reason)
                _log(current_profile, decision.reason, replicas=decision.replicas, intensity=intensity, lag=lag)

            self.reconcile_backfill(conn, forecast_points, intensity, lag, now)

        with self.lock:
            return {"profile": self.current_profile, "replicas": self.current_replicas, "reason": decision.reason}

    def status_snapshot(self) -> dict:
        pending_backfill = 0
        try:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM backfill_periods WHERE status IN ('pending', 'scheduled', 'running')"
                ).fetchone()
                pending_backfill = int(row["n"])
        except Exception:
            pass
        with self.lock:
            now = datetime.now(timezone.utc)
            ov = self.override if (self.override and now < self.override.expires_at) else None
            cooldown_remaining = 0
            if self.last_switch_at is not None and self.thresholds.cooldown_seconds > 0:
                elapsed = (now - self.last_switch_at).total_seconds()
                cooldown_remaining = max(0, int(round(self.thresholds.cooldown_seconds - elapsed)))
            band = None
            if self.latest_intensity is not None:
                if self.latest_intensity < self.thresholds.low_max_gco2_kwh:
                    band = "low"
                elif self.latest_intensity >= self.thresholds.high_min_gco2_kwh:
                    band = "high"
                else:
                    band = "medium"
            return {
                "profile": self.current_profile,
                "replicas": self.current_replicas,
                "override": {"profile": ov.profile, "expires_at": _iso_utc(ov.expires_at), "reason": ov.reason} if ov else None,
                "aftershock_boost": self.aftershock_active,
                "latest_intensity_gco2_kwh": self.latest_intensity,
                "band": band,
                "kafka_lag": self.latest_lag,
                "pending_backfill_count": pending_backfill,
                "cooldown_remaining_seconds": cooldown_remaining,
                "eco_started_at": _iso_utc(self.eco_started_at),
                "thresholds": {
                    "low_max_gco2_kwh": self.thresholds.low_max_gco2_kwh,
                    "high_min_gco2_kwh": self.thresholds.high_min_gco2_kwh,
                    "cooldown_seconds": self.thresholds.cooldown_seconds,
                },
            }


controller = Controller()
wake_event = threading.Event()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready():
    try:
        with controller._connect() as conn:
            conn.execute("SELECT 1 FROM profile_changes, backfill_periods LIMIT 0")
    except (psycopg.OperationalError, UndefinedTable) as error:
        raise HTTPException(status_code=503, detail="Database is unavailable") from error
    return {"status": "ready"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/status")
def get_status():
    return controller.status_snapshot()


@app.post("/override")
def set_override(body: OverrideRequest):
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=body.duration_minutes)
    with controller.lock:
        controller.override = OverrideState(profile=body.profile, expires_at=expires_at, reason=body.reason)
    wake_event.set()
    _log(body.profile, "override_set", duration_minutes=body.duration_minutes, detail=body.reason)
    return controller.status_snapshot()


@app.delete("/override")
def clear_override():
    with controller.lock:
        controller.override = None
    wake_event.set()
    _log(controller.current_profile, "override_cleared")
    return controller.status_snapshot()


@app.put("/thresholds")
def update_thresholds(body: ThresholdsRequest):
    if body.low_max_gco2_kwh >= body.high_min_gco2_kwh:
        raise HTTPException(status_code=422, detail="low_max_gco2_kwh must be less than high_min_gco2_kwh")
    with controller.lock:
        controller.thresholds.low_max_gco2_kwh = body.low_max_gco2_kwh
        controller.thresholds.high_min_gco2_kwh = body.high_min_gco2_kwh
        controller.thresholds.cooldown_seconds = body.cooldown_seconds
    wake_event.set()
    _log(controller.current_profile, "thresholds_updated", low_max=body.low_max_gco2_kwh, high_min=body.high_min_gco2_kwh, cooldown_seconds=body.cooldown_seconds)
    return controller.status_snapshot()


@app.post("/reconcile")
def trigger_reconcile():
    wake_event.set()
    _log(controller.current_profile, "reconcile_triggered")
    return controller.status_snapshot()


def _reconcile_loop(stop_event: threading.Event, interval_s: float) -> None:
    controller.sync_active_from_k8s()
    while not stop_event.is_set():
        wake_event.clear()
        try:
            controller.reconcile_once()
        except Exception as error:
            _log(controller.current_profile, "reconcile_error", error=str(error))
        # Check again as soon as the cooldown ends, so a waiting switch starts at 0 s.
        wait_s = interval_s
        if controller.last_switch_at is not None:
            left = controller.thresholds.cooldown_seconds - (datetime.now(timezone.utc) - controller.last_switch_at).total_seconds()
            if left > 0:
                wait_s = min(interval_s, left + 1)
        wake_event.wait(wait_s)


if __name__ == "__main__":
    start_http_server(int(os.environ.get("METRICS_PORT", "9100")))
    stop = threading.Event()
    interval = float(os.environ.get("RECONCILE_INTERVAL_SECONDS", "30"))
    threading.Thread(target=_reconcile_loop, args=(stop, interval), daemon=True).start()
    try:
        uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8002")), access_log=False)
    finally:
        stop.set()
