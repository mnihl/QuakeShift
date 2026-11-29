"""Serve grid carbon intensity and forecast from a JSON scenario or Energy-Charts."""

import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import uvicorn
from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest, start_http_server

DEFAULT_SCENARIO = Path(__file__).resolve().parent / "scenarios" / "default.json"
ENERGY_CHARTS_URL = "https://api.energy-charts.info/signal?country={country}"
FOSSIL_RESIDUAL_GCO2_KWH = 450.0  # European non-renewable mix estimate: (100 - ren_share_%) * 4.5

app = FastAPI(title="QuakeShift Carbon Signal")
CARBON_INTENSITY = Gauge(
    "quakeshift_carbon_intensity_gco2_kwh",
    "Current electricity grid carbon intensity in gCO2e/kWh.",
    ("source",),
)

_START_MONO = time.monotonic()
_FEED_CACHE: dict[str, tuple[float, list[tuple[int, float]]]] = {}


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _log(reason: str, **fields) -> None:
    record = {
        "timestamp": _iso_utc(datetime.now(timezone.utc)),
        "service": "carbon-signal",
        "profile": "none",
        "reason": reason,
        **fields,
    }
    print(json.dumps(record, separators=(",", ":")), flush=True)


def classify_band(intensity: float, low_max: float = 150.0, high_min: float = 300.0) -> str:
    if intensity < low_max:
        return "low"
    if intensity >= high_min:
        return "high"
    return "medium"


def load_scenario(path: str | Path | None = None) -> dict:
    target = Path(path or os.environ.get("CARBON_SCENARIO_FILE") or DEFAULT_SCENARIO)
    data = json.loads(target.read_text(encoding="utf-8"))
    if not data.get("points"):
        raise ValueError(f"Scenario {target} must contain at least one point")
    return data


def scenario_reading(scenario: dict, now: datetime | None = None, elapsed_s: float | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    step_s = float(os.environ.get("SCENARIO_STEP_SECONDS") or scenario.get("step_seconds", 60))
    elapsed = (time.monotonic() - _START_MONO) if elapsed_s is None else elapsed_s
    points = scenario["points"]
    idx = int(max(0.0, elapsed) // step_s) % len(points)
    current = round(float(points[idx]["intensity_gco2_kwh"]), 1)
    zone = os.environ.get("CARBON_ZONE") or scenario.get("zone", "AT")
    return {
        "timestamp": _iso_utc(now),
        "intensity_gco2_kwh": current,
        "band": classify_band(current),
        "source": "scenario",
        "zone": zone,
    }


def scenario_forecast(scenario: dict, hours: int, now: datetime | None = None, elapsed_s: float | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    step_s = float(os.environ.get("SCENARIO_STEP_SECONDS") or scenario.get("step_seconds", 60))
    elapsed = (time.monotonic() - _START_MONO) if elapsed_s is None else elapsed_s
    points = scenario["points"]
    base_idx = int(max(0.0, elapsed) // step_s)
    horizon_s = hours * 3600
    n_steps = min(48, max(len(points), int(horizon_s // step_s)))
    zone = os.environ.get("CARBON_ZONE") or scenario.get("zone", "AT")
    forecast_points = [
        {
            "timestamp": _iso_utc(now + timedelta(seconds=step_s * offset)),
            "intensity_gco2_kwh": round(float(points[(base_idx + offset) % len(points)]["intensity_gco2_kwh"]), 1),
        }
        for offset in range(1, n_steps + 1)
        if step_s * offset <= horizon_s
    ]
    return {"source": "scenario", "zone": zone, "points": forecast_points}


def fetch_energy_charts(zone: str, *, ttl_s: float = 900.0) -> list[tuple[int, float]]:
    """Return cached (unix_seconds, estimated_gco2_kwh) pairs from Fraunhofer Energy-Charts."""
    country = zone.strip().lower()
    cached = _FEED_CACHE.get(country)
    if cached and (time.monotonic() - cached[0]) < ttl_s:
        return cached[1]
    url = ENERGY_CHARTS_URL.format(country=country)
    with urlopen(url, timeout=8) as resp:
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


def _active_source() -> str:
    return os.environ.get("CARBON_SOURCE", "scenario").strip().lower()


def _active_zone(scenario: dict) -> str:
    return (os.environ.get("CARBON_ZONE") or scenario.get("zone", "AT")).strip().upper()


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
    source = _active_source()
    zone = _active_zone(scenario)
    now = datetime.now(timezone.utc)

    if source == "energy-charts":
        try:
            pairs = fetch_energy_charts(zone)
            now_ts = int(now.timestamp())
            past = [p for p in pairs if p[0] <= now_ts]
            ts, value = past[-1] if past else pairs[0]
            result = {
                "timestamp": _iso_utc(datetime.fromtimestamp(ts, tz=timezone.utc)),
                "intensity_gco2_kwh": value,
                "band": classify_band(value),
                "source": "energy-charts",
                "zone": zone,
            }
            CARBON_INTENSITY.labels("energy-charts").set(value)
            _log("intensity_served", source="energy-charts", zone=zone, band=result["band"], intensity_gco2_kwh=value)
            return result
        except (URLError, TimeoutError, ValueError, OSError) as error:
            _log("energy_charts_fallback", zone=zone, error=str(error))

    result = scenario_reading(scenario, now=now)
    CARBON_INTENSITY.labels("scenario").set(result["intensity_gco2_kwh"])
    _log("intensity_served", source="scenario", zone=result["zone"], band=result["band"], intensity_gco2_kwh=result["intensity_gco2_kwh"])
    return result


@app.get("/forecast")
def get_forecast(hours: int = Query(default=24, ge=1, le=168)):
    scenario = load_scenario()
    source = _active_source()
    zone = _active_zone(scenario)
    now = datetime.now(timezone.utc)

    if source == "energy-charts":
        try:
            pairs = fetch_energy_charts(zone)
            now_ts = int(now.timestamp())
            end_ts = now_ts + hours * 3600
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
        except (URLError, TimeoutError, ValueError, OSError) as error:
            _log("energy_charts_forecast_fallback", zone=zone, error=str(error))

    return scenario_forecast(scenario, hours=hours, now=now)


if __name__ == "__main__":
    start_http_server(int(os.environ.get("METRICS_PORT", "9100")))
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8001")), access_log=False)
