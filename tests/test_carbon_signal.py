"""Tests for carbon-signal scenario replay, Energy-Charts feed, probes, metrics, and K8s manifest."""

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml
from fastapi import HTTPException

from carbon_signal import __main__ as signal

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_scenario_cycles_through_low_medium_high_and_forecast():
    scenario = signal.load_scenario()
    now = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)

    low = signal.scenario_reading(scenario, now=now, elapsed_s=0)
    med = signal.scenario_reading(scenario, now=now, elapsed_s=60)
    high = signal.scenario_reading(scenario, now=now, elapsed_s=120)
    wrapped = signal.scenario_reading(scenario, now=now, elapsed_s=360)

    assert (low["band"], med["band"], high["band"]) == ("low", "medium", "high")
    assert wrapped["intensity_gco2_kwh"] == low["intensity_gco2_kwh"]
    assert set(low) == {"timestamp", "intensity_gco2_kwh", "band", "source", "zone"}

    forecast = signal.scenario_forecast(scenario, hours=1, now=now, elapsed_s=0)
    assert forecast["source"] == "scenario" and forecast["zone"] == "AT"
    assert len(forecast["points"]) >= 6
    assert forecast["points"][0]["intensity_gco2_kwh"] == med["intensity_gco2_kwh"]


def test_energy_charts_feed_and_graceful_fallback(monkeypatch):
    signal._FEED_CACHE.clear()
    now_ts = int(datetime.now(timezone.utc).timestamp())
    fake_pairs = [(now_ts - 900, 120.0), (now_ts + 900, 180.0), (now_ts + 3600, 90.0), (now_ts + 7200, 310.0)]

    monkeypatch.setenv("CARBON_SOURCE", "energy-charts")
    monkeypatch.setenv("CARBON_ZONE", "AT")
    monkeypatch.setattr(signal, "fetch_energy_charts", Mock(return_value=fake_pairs))

    intensity = signal.get_intensity()
    assert intensity["source"] == "energy-charts"
    assert intensity["intensity_gco2_kwh"] == 120.0
    assert intensity["band"] == "low"

    forecast = signal.get_forecast(hours=4)
    assert forecast["source"] == "energy-charts"
    assert len(forecast["points"]) >= 1

    # Unreachable feed falls back cleanly to the repeatable scenario.
    monkeypatch.setattr(signal, "fetch_energy_charts", Mock(side_effect=TimeoutError("offline")))
    fallback = signal.get_intensity()
    assert fallback["source"] == "scenario"
    assert signal.get_forecast(hours=2)["source"] == "scenario"


def test_health_ready_metrics_and_k8s_manifest(monkeypatch):
    assert signal.health() == {"status": "ok"}
    assert signal.ready() == {"status": "ready"}
    signal.get_intensity()
    assert "quakeshift_carbon_intensity_gco2_kwh" in signal.metrics().body.decode("utf-8")

    monkeypatch.setenv("CARBON_SCENARIO_FILE", "does-not-exist.json")
    with pytest.raises(HTTPException) as exc:
        signal.ready()
    assert exc.value.status_code == 503

    docs = list(yaml.safe_load_all((REPO_ROOT / "k8s/carbon-signal/deployment.yaml").read_text(encoding="utf-8")))
    dep, svc = docs[0], docs[1]
    assert dep["kind"] == "Deployment" and dep["metadata"]["namespace"] == "quakeshift"
    assert dep["spec"]["template"]["metadata"]["annotations"]["prometheus.io/scrape"] == "true"
    assert dep["spec"]["template"]["spec"]["containers"][0]["readinessProbe"]["httpGet"]["path"] == "/ready"
    assert svc["kind"] == "Service" and svc["spec"]["ports"][0]["port"] == 8001
