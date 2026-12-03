"""Serve grid carbon intensity and forecast from a JSON scenario or Energy-Charts."""

import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal
from urllib.error import URLError
from urllib.request import urlopen

import uvicorn
from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest, start_http_server
from pydantic import BaseModel, Field

DEFAULT_SCENARIO = Path(__file__).resolve().parent / "scenarios" / "default.json"
ENERGY_CHARTS_URL = "https://api.energy-charts.info/signal?country={country}"
FOSSIL_RESIDUAL_GCO2_KWH = 450.0  # European non-renewable mix estimate: (100 - ren_share_%) * 4.5

app = FastAPI(title="QuakeShift Carbon Signal")
CARBON_INTENSITY = Gauge("quakeshift_carbon_intensity_gco2_kwh", "Grid carbon intensity in gCO2e/kWh.", ("source",))

_START_MONO = time.monotonic()
_STATE_LOCK = threading.Lock()
_STEP_OFFSET = 0
_PINNED_INTENSITY: float | None = None
_FEED_CACHE: dict[str, tuple[float, list[tuple[int, float]]]] = {}


class ScenarioControlRequest(BaseModel):
    action: Literal["next", "prev", "select", "pin", "resume"]
    index: int | None = None
    intensity_gco2_kwh: float | None = Field(default=None, ge=0.0, le=2000.0)


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _log(reason: str, **fields) -> None:
    record = {"timestamp": _iso_utc(datetime.now(timezone.utc)), "service": "carbon-signal", "profile": "none", "reason": reason, **fields}
    print(json.dumps(record, separators=(",", ":")), flush=True)


def classify_band(intensity: float, low_max: float = 150.0, high_min: float = 300.0) -> str:
    return "low" if intensity < low_max else ("high" if intensity >= high_min else "medium")


def load_scenario(path: str | Path | None = None) -> dict:
    target = Path(path or os.environ.get("CARBON_SCENARIO_FILE") or DEFAULT_SCENARIO)
    data = json.loads(target.read_text(encoding="utf-8"))
    if not data.get("points"):
        raise ValueError(f"Scenario {target} must contain at least one point")
    return data


def _scenario_cursor(scenario: dict, now: datetime | None, elapsed_s: float | None) -> tuple[datetime, float, int, str]:
    now = now or datetime.now(timezone.utc)
    step_s = float(os.environ.get("SCENARIO_STEP_SECONDS") or scenario.get("step_seconds", 60))
    zone = (os.environ.get("CARBON_ZONE") or scenario.get("zone", "AT")).strip().upper()
    if elapsed_s is None:
        elapsed = time.monotonic() - _START_MONO
        with _STATE_LOCK:
            offset = _STEP_OFFSET
        base_idx = int(max(0.0, elapsed) // step_s) + offset
    else:
        base_idx = int(max(0.0, elapsed_s) // step_s)
    return now, step_s, base_idx, zone


def scenario_reading(scenario: dict, now: datetime | None = None, elapsed_s: float | None = None) -> dict:
    now, _, base_idx, zone = _scenario_cursor(scenario, now, elapsed_s)
    points = scenario["points"]
    if elapsed_s is None:
        with _STATE_LOCK:
            pinned = _PINNED_INTENSITY
        if pinned is not None:
            current = round(float(pinned), 1)
            return {"timestamp": _iso_utc(now), "intensity_gco2_kwh": current, "band": classify_band(current), "source": "scenario", "zone": zone}
    current = round(float(points[base_idx % len(points)]["intensity_gco2_kwh"]), 1)
    return {"timestamp": _iso_utc(now), "intensity_gco2_kwh": current, "band": classify_band(current), "source": "scenario", "zone": zone}


def scenario_forecast(scenario: dict, hours: int, now: datetime | None = None, elapsed_s: float | None = None) -> dict:
    now, step_s, base_idx, zone = _scenario_cursor(scenario, now, elapsed_s)
    points = scenario["points"]
    horizon_s = hours * 3600
    n_steps = min(48, max(len(points), int(horizon_s // step_s)))
    return {
        "source": "scenario",
        "zone": zone,
        "points": [
            {
                "timestamp": _iso_utc(now + timedelta(seconds=step_s * offset)),
                "intensity_gco2_kwh": round(float(points[(base_idx + offset) % len(points)]["intensity_gco2_kwh"]), 1),
            }
            for offset in range(1, n_steps + 1)
            if step_s * offset <= horizon_s
        ],
    }


def fetch_energy_charts(zone: str, *, ttl_s: float = 900.0) -> list[tuple[int, float]]:
    """Return cached (unix_seconds, estimated_gco2_kwh) pairs from Fraunhofer Energy-Charts."""
    country = zone.strip().lower()
    cached = _FEED_CACHE.get(country)
    if cached and (time.monotonic() - cached[0]) < ttl_s:
        return cached[1]
    with urlopen(ENERGY_CHARTS_URL.format(country=country), timeout=8) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    pairs = [
        (int(ts), round(max(0.0, (100.0 - float(share)) * (FOSSIL_RESIDUAL_GCO2_KWH / 100.0)), 1))
        for ts, share in zip(payload.get("unix_seconds", []), payload.get("share", []))
        if share is not None
    ]
    if not pairs:
        raise ValueError(f"Energy-Charts returned no points for country={country!r}")
    _FEED_CACHE[country] = (time.monotonic(), pairs)
    return pairs


def _try_energy_charts(zone: str, fallback_reason: str) -> list[tuple[int, float]] | None:
    if os.environ.get("CARBON_SOURCE", "scenario").strip().lower() != "energy-charts":
        return None
    try:
        return fetch_energy_charts(zone)
    except (URLError, TimeoutError, ValueError, OSError) as error:
        _log(fallback_reason, zone=zone, error=str(error))
        return None


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready():
    try:
        load_scenario()
    except (OSError, ValueError) as error:
        raise HTTPException(status_code=503, detail=f"Scenario unavailable: {error}") from error
    return {"status": "ready"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/intensity")
def get_intensity():
    scenario = load_scenario()
    now, _, _, zone = _scenario_cursor(scenario, None, None)
    pairs = _try_energy_charts(zone, "energy_charts_fallback")
    if pairs:
        now_ts = int(now.timestamp())
        ts, value = next((p for p in reversed(pairs) if p[0] <= now_ts), pairs[0])
        result = {
            "timestamp": _iso_utc(datetime.fromtimestamp(ts, tz=timezone.utc)),
            "intensity_gco2_kwh": value,
            "band": classify_band(value),
            "source": "energy-charts",
            "zone": zone,
        }
    else:
        result = scenario_reading(scenario, now=now)

    CARBON_INTENSITY.labels(result["source"]).set(result["intensity_gco2_kwh"])
    _log("intensity_served", source=result["source"], zone=result["zone"], band=result["band"], intensity_gco2_kwh=result["intensity_gco2_kwh"])
    return result


@app.get("/forecast")
def get_forecast(hours: int = Query(default=24, ge=1, le=168)):
    scenario = load_scenario()
    now, _, _, zone = _scenario_cursor(scenario, None, None)
    pairs = _try_energy_charts(zone, "energy_charts_forecast_fallback")
    if pairs:
        now_ts, end_ts = int(now.timestamp()), int(now.timestamp()) + hours * 3600
        # Sample hourly (every 4th 15-min point) to keep forecast payloads compact.
        future = [p for p in pairs if now_ts < p[0] <= end_ts][::4]
        if future:
            return {
                "source": "energy-charts",
                "zone": zone,
                "points": [
                    {"timestamp": _iso_utc(datetime.fromtimestamp(ts, tz=timezone.utc)), "intensity_gco2_kwh": val}
                    for ts, val in future
                ],
            }
    return scenario_forecast(scenario, hours=hours, now=now)


def _scenario_snapshot(scenario: dict, now: datetime | None = None) -> dict:
    now, step_s, base_idx, zone = _scenario_cursor(scenario, now, None)
    points = scenario["points"]
    current = scenario_reading(scenario, now=now)
    with _STATE_LOCK:
        pinned = _PINNED_INTENSITY
    return {
        "source": os.environ.get("CARBON_SOURCE", "scenario").strip().lower(),
        "zone": zone,
        "step_seconds": step_s,
        "current_index": base_idx % len(points),
        "pinned_intensity_gco2_kwh": pinned,
        "current": current,
        "points": [
            {
                "index": idx,
                "intensity_gco2_kwh": round(float(pt["intensity_gco2_kwh"]), 1),
                "label": pt.get("label", f"step-{idx + 1}"),
                "band": classify_band(float(pt["intensity_gco2_kwh"])),
            }
            for idx, pt in enumerate(points)
        ],
    }


@app.get("/scenario")
def get_scenario():
    return _scenario_snapshot(load_scenario())


@app.post("/scenario")
def control_scenario(body: ScenarioControlRequest):
    global _STEP_OFFSET, _PINNED_INTENSITY
    scenario = load_scenario()
    points = scenario["points"]
    now = datetime.now(timezone.utc)
    step_s = float(os.environ.get("SCENARIO_STEP_SECONDS") or scenario.get("step_seconds", 60))
    raw_idx = int(max(0.0, time.monotonic() - _START_MONO) // step_s)

    with _STATE_LOCK:
        if body.action == "next":
            _PINNED_INTENSITY = None
            _STEP_OFFSET += 1
        elif body.action == "prev":
            _PINNED_INTENSITY = None
            _STEP_OFFSET -= 1
        elif body.action == "select":
            if body.index is None:
                raise HTTPException(status_code=422, detail="index is required for select")
            _PINNED_INTENSITY = None
            target = body.index % len(points)
            _STEP_OFFSET = target - (raw_idx % len(points))
        elif body.action == "pin":
            if body.intensity_gco2_kwh is None:
                raise HTTPException(status_code=422, detail="intensity_gco2_kwh is required for pin")
            _PINNED_INTENSITY = round(float(body.intensity_gco2_kwh), 1)
        elif body.action == "resume":
            _PINNED_INTENSITY = None

    snapshot = _scenario_snapshot(scenario, now=now)
    CARBON_INTENSITY.labels(snapshot["current"]["source"]).set(snapshot["current"]["intensity_gco2_kwh"])
    _log(
        "scenario_control",
        action=body.action,
        intensity_gco2_kwh=snapshot["current"]["intensity_gco2_kwh"],
        band=snapshot["current"]["band"],
        pinned=snapshot["pinned_intensity_gco2_kwh"],
    )
    return snapshot


if __name__ == "__main__":
    start_http_server(int(os.environ.get("METRICS_PORT", "9100")))
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8001")), access_log=False)
