import json
import threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock

import pytest
from fastapi import HTTPException

from results_api import __main__ as api
from results_api.report import build_carbon_report


def test_event_filters_use_arrival_time_and_original_detection(monkeypatch):
    since = datetime.fromisoformat("2023-03-09T19:08:00Z")
    until = datetime.fromisoformat("2023-03-09T19:09:00Z")
    fetch = Mock(return_value=[{"id": 1}])
    monkeypatch.setattr(api, "fetch_rows", fetch)

    assert api.list_events(since, until, "balanced", "live") == [{"id": 1}]
    query, parameters = fetch.call_args.args
    assert "WHERE first_pick_time >= %s AND first_pick_time < %s" in query
    assert "AND detected_by_profile = %s AND source = %s" in query
    assert parameters == [since, until, "balanced", "live"]


def test_inverted_time_range_is_rejected():
    since = datetime.fromisoformat("2023-03-09T19:09:00Z")
    until = datetime.fromisoformat("2023-03-09T19:08:00Z")
    with pytest.raises(HTTPException) as error:
        api.list_events(since=since, until=until)
    assert error.value.status_code == 422


def test_event_details_include_picks_and_missing_event_returns_404(monkeypatch):
    event = {"id": 1, "picks": [{"station": "IV.ATVO", "phase": "P"}]}
    fetch = Mock(side_effect=[[event], []])
    monkeypatch.setattr(api, "fetch_rows", fetch)

    assert api.get_event(1) == event
    with pytest.raises(HTTPException) as error:
        api.get_event(2)
    assert error.value.status_code == 404


def test_readiness_returns_503_when_postgres_is_unreachable(monkeypatch):
    connect = Mock(side_effect=api.psycopg.OperationalError("unreachable"))
    monkeypatch.setattr(api.psycopg, "connect", connect)

    assert api.health() == {"status": "ok"}
    with pytest.raises(HTTPException) as error:
        api.ready()
    assert error.value.status_code == 503


def test_operator_page_and_carbon_report(monkeypatch):
    page = api.index().body.decode("utf-8")
    assert "QuakeShift Operator Console" in page
    assert "/controller/override" in page and "/controller/thresholds" in page and "/report/carbon" in page

    events = [
        {"detected_by_profile": "performance", "source": "live", "updated_by": "live"},
        {"detected_by_profile": "performance", "source": "backfill", "updated_by": "backfill"},
    ]
    backfills = [{"status": "done"}]
    measured = {
        "clip": "umbertide", "mode": "carbon_aware", "reference_count": 1, "matches": {"emsc": 7},
        "observation_s": 260, "host_energy_kwh": 0.01, "host_emissions_gco2e": 2, "estimated_cost_eur": 0.001,
    }
    baseline = dict(measured, mode="always_performance", matches={}, host_emissions_gco2e=4)
    quiet = dict(measured, reference_count=0, clip="tyrol_quiet", host_emissions_gco2e=10)
    recovery = dict(baseline, clip="tyrol_small", study="backfill_recovery")
    report = build_carbon_report(events, backfills, [measured, baseline, quiet, recovery])
    assert report["actual"]["recall_pct"] == 100
    assert report["baselines"]["always_performance"]["recall_pct"] == 0
    assert report["baselines"]["always_eco"]["recall_pct"] is None
    assert report["quiet_experiments"] == [quiet]
    assert report["recovery_experiments"] == [recovery]

    monkeypatch.setattr(api, "fetch_rows", Mock(side_effect=[events, backfills]))
    monkeypatch.setattr(api, "read_replay_results", Mock(return_value=[]))
    monkeypatch.setattr(api, "fetch_host_energy_kwh", Mock(return_value=None))
    endpoint_report = api.carbon_report()
    assert endpoint_report["events"]["backfill_added"] == 1 and endpoint_report["backfill_periods"]["done"] == 1
    assert endpoint_report["actual"]["recall_pct"] is None


def test_controller_proxy_against_stub_controller_url(monkeypatch):
    received = []

    class StubController(BaseHTTPRequestHandler):
        def _reply(self, code, payload):
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            received.append(("GET", self.path, None))
            self._reply(200, {"profile": "balanced", "replicas": 1, "override": None})

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
            received.append(("POST", self.path, body))
            self._reply(200, {"profile": body["profile"], "override": body})

        def do_DELETE(self):
            received.append(("DELETE", self.path, None))
            self._reply(200, {"profile": "balanced", "override": None})

        def do_PUT(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
            received.append(("PUT", self.path, body))
            if body["low_max_gco2_kwh"] >= body["high_min_gco2_kwh"]:
                self._reply(422, {"detail": "invalid band"})
            else:
                self._reply(200, {"thresholds": body})

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), StubController)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    monkeypatch.setenv("CONTROLLER_URL", f"http://127.0.0.1:{port}")
    try:
        assert api.controller_status()["profile"] == "balanced"
        ov = api.proxy_controller("POST", "/override", json.dumps({"profile": "eco", "duration_minutes": 10, "reason": "test"}).encode())
        assert ov["override"]["profile"] == "eco"
        assert api.controller_clear_override()["override"] is None
        th = api.proxy_controller("PUT", "/thresholds", json.dumps({"low_max_gco2_kwh": 140, "high_min_gco2_kwh": 290, "cooldown_seconds": 120}).encode())
        assert th["thresholds"]["low_max_gco2_kwh"] == 140
        with pytest.raises(HTTPException) as bad:
            api.proxy_controller("PUT", "/thresholds", json.dumps({"low_max_gco2_kwh": 300, "high_min_gco2_kwh": 200, "cooldown_seconds": 60}).encode())
        assert bad.value.status_code == 422
    finally:
        server.shutdown()
    assert [r[:2] for r in received] == [("GET", "/status"), ("POST", "/override"), ("DELETE", "/override"), ("PUT", "/thresholds"), ("PUT", "/thresholds")]


def test_geo_catalog_backfills_and_normalized_carbon_summary(monkeypatch):
    geo = api.geo_catalog()
    assert set(geo["regions"]) == {"IV", "OE"}
    assert len(geo["stations"]) == 15
    assert any(s["id"] == "IV.ATVO" and s["is_core"] for s in geo["stations"])
    assert any(e["event_id"] == "20230309_0000266" for e in geo["reference_events"])

    sample_backfills = [{"id": 1, "status": "scheduled", "events_added": 0, "events_updated": 0}]
    monkeypatch.setattr(api, "fetch_rows", Mock(return_value=sample_backfills))
    assert api.list_backfills() == sample_backfills

    real_measurements = api.read_replay_results()
    report = build_carbon_report([], [], real_measurements)
    q = report["quiet_summary"]
    assert q["modes"]["carbon_aware"]["picker_gco2e_per_station_hour"] > 0
    assert q["modes"]["always_performance"]["picker_gco2e_per_station_hour"] > q["modes"]["carbon_aware"]["picker_gco2e_per_station_hour"]
    assert q["savings_vs_always_performance"]["picker_emissions_pct"] > 60
    assert all(row["host_gco2e_per_station_hour"] is not None for row in report["earthquake_summary"])


def test_system_status_and_timeline_handle_unavailable_services(monkeypatch):
    monkeypatch.setattr(api, "fetch_rows", Mock(side_effect=HTTPException(status_code=503, detail="DB down")))
    monkeypatch.setattr(api, "_http_json", Mock(return_value=(False, 502, "offline")))
    monkeypatch.setattr(api, "_tcp_reachable", Mock(return_value=False))
    monkeypatch.setattr(api, "_prom_query", Mock(return_value=None))
    monkeypatch.setattr(api, "_prom_query_range", Mock(return_value=None))

    status = api.system_status()
    assert status["services"]["results-api"]["reachable"] is True
    assert status["services"]["postgres"]["reachable"] is False
    assert status["services"]["carbon-controller"]["reachable"] is False
    assert status["services"]["kafka"]["reachable"] is False

    timeline = api.carbon_timeline(minutes=15)
    assert timeline["availability"]["database"] is False
    assert timeline["availability"]["prometheus"] is False
    assert timeline["thresholds"]["low_max_gco2_kwh"] == 150.0


def test_demo_clear_events_truncates_events_and_association_picks(monkeypatch):
    executed = []

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql):
            executed.append(sql)
            return Mock(fetchone=Mock(return_value=(3,)))

    monkeypatch.setattr(api.psycopg, "connect", Mock(return_value=FakeConn()))
    wake = Mock(return_value=(True, 200, {}))
    monkeypatch.setattr(api, "_http_json", wake)

    assert api.demo_clear_events() == {"cleared_events": 3}
    assert any("TRUNCATE TABLE events, association_picks RESTART IDENTITY" in sql for sql in executed)
    assert wake.call_args.args[:2] == ("POST", "http://carbon-controller.quakeshift.svc:8002/reconcile")

    monkeypatch.setattr(api.psycopg, "connect", Mock(side_effect=api.psycopg.OperationalError("down")))
    with pytest.raises(HTTPException) as err:
        api.demo_clear_events()
    assert err.value.status_code == 503
