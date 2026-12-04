"""Tests for carbon-controller policy rules, safe switch/rollback, backfill lifecycle, API, and RBAC."""

import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml
from fastapi import HTTPException

from carbon_controller import __main__ as ctrl_mod
from carbon_controller.k8s import K8sClient
from carbon_controller.policy import (
    OverrideState,
    Thresholds,
    choose_backfill_schedule,
    choose_profile_and_replicas,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)


def test_carbon_bands_hysteresis_and_cooldown():
    t = Thresholds(low_max_gco2_kwh=150, high_min_gco2_kwh=300, cooldown_seconds=180, hysteresis_gco2_kwh=15)

    # Clean -> performance; dirty -> eco.
    assert choose_profile_and_replicas("balanced", 1, 120, 0, thresholds=t, now=NOW).profile == "performance"
    assert choose_profile_and_replicas("balanced", 1, 330, 0, thresholds=t, now=NOW).profile == "eco"

    # Hysteresis deadband prevents flapping right around 150 and 300.
    assert choose_profile_and_replicas("performance", 1, 158, 0, thresholds=t, now=NOW).profile == "performance"
    assert choose_profile_and_replicas("eco", 1, 292, 0, thresholds=t, now=NOW).profile == "eco"
    assert choose_profile_and_replicas("eco", 1, 280, 0, thresholds=t, now=NOW).profile == "balanced"

    # Cooldown blocks rapid switching until cooldown_seconds elapse.
    recent = NOW - timedelta(seconds=60)
    held = choose_profile_and_replicas("balanced", 1, 350, 0, thresholds=t, now=NOW, last_switch_at=recent)
    assert held.profile == "balanced" and held.reason == "cooldown_active"
    expired = NOW - timedelta(seconds=181)
    assert choose_profile_and_replicas("balanced", 1, 350, 0, thresholds=t, now=NOW, last_switch_at=expired).profile == "eco"


def test_lag_scales_replicas_before_stepping_down_and_boost_override_priority():
    t = Thresholds(max_replicas=3, lag_scale_up=12, lag_scale_down=2)

    # High lag scales active mode 1 -> 2 -> 3 first.
    up1 = choose_profile_and_replicas("performance", 1, 100, 20, thresholds=t, now=NOW)
    assert (up1.profile, up1.replicas, up1.reason) == ("performance", 2, "lag_scale_up")

    # Sustained high lag at max replicas steps down to lighter mode.
    step = choose_profile_and_replicas("performance", 3, 100, 25, thresholds=t, now=NOW, sustained_high_lag=True)
    assert (step.profile, step.replicas, step.reason) == ("balanced", 3, "lag_step_down")

    # Low lag scales replicas back down.
    down = choose_profile_and_replicas("balanced", 3, 200, 0, thresholds=t, now=NOW)
    assert (down.profile, down.replicas, down.reason) == ("balanced", 2, "lag_scale_down")

    # Aftershock boost forces performance even on dirty grid; manual override beats aftershock.
    boost = choose_profile_and_replicas("eco", 1, 400, 0, thresholds=t, now=NOW, aftershock_active=True)
    assert boost.profile == "performance" and boost.reason == "aftershock_boost"

    ov = OverrideState("eco", NOW + timedelta(minutes=10), "maintenance")
    forced = choose_profile_and_replicas("balanced", 1, 80, 0, thresholds=t, now=NOW, override=ov, aftershock_active=True)
    assert forced.profile == "eco" and forced.reason == "override:maintenance"


def test_backfill_schedule_picks_cleanest_slot_before_retention():
    deadline = NOW + timedelta(days=6)
    forecast = [
        {"timestamp": (NOW + timedelta(hours=1)).isoformat(), "intensity_gco2_kwh": 260.0},
        {"timestamp": (NOW + timedelta(hours=3)).isoformat(), "intensity_gco2_kwh": 95.0},
        {"timestamp": (NOW + timedelta(hours=5)).isoformat(), "intensity_gco2_kwh": 110.0},
    ]
    slot = choose_backfill_schedule(forecast, deadline, low_max_gco2_kwh=150.0, now=NOW)
    assert slot == NOW + timedelta(hours=3)

    # Near retention deadline (<12h) runs immediately even if forecast is dirty.
    urgent = choose_backfill_schedule(
        [{"timestamp": (NOW + timedelta(hours=1)).isoformat(), "intensity_gco2_kwh": 350.0}],
        NOW + timedelta(hours=8),
        low_max_gco2_kwh=150.0,
        now=NOW,
    )
    assert urgent == NOW


def test_switch_profile_waits_for_readiness_and_rolls_back_on_failure():
    fake_k8s = Mock()
    fake_k8s.wait_deployment_ready.return_value = True
    fake_conn = Mock()
    c = ctrl_mod.Controller(k8s=fake_k8s, dsn="unused")
    c.current_profile = "balanced"

    # Successful switch scales target up, waits, scales old down, and records eco start + DB row.
    assert c.switch_profile("eco", 1, 350.0, 0, "carbon_band:eco", NOW, fake_conn)
    assert fake_k8s.scale_deployment.call_args_list == [(("picker-eco", 1),), (("picker-balanced", 0),)]
    assert c.current_profile == "eco" and c.eco_started_at == NOW
    assert fake_conn.execute.call_count == 1  # profile_changes INSERT

    # Failed readiness rolls target back to 0 and keeps current eco deployment active.
    fake_k8s.reset_mock()
    fake_conn.reset_mock()
    fake_k8s.wait_deployment_ready.return_value = False
    assert not c.switch_profile("performance", 1, 90.0, 0, "carbon_band:performance", NOW + timedelta(minutes=5), fake_conn)
    assert fake_k8s.scale_deployment.call_args_list == [(("picker-performance", 1),), (("picker-performance", 0),)]
    assert c.current_profile == "eco" and fake_conn.execute.call_count == 0


def test_controller_api_override_thresholds_and_rbac_manifests(monkeypatch):
    monkeypatch.setattr(ctrl_mod.controller, "_connect", Mock(side_effect=ctrl_mod.psycopg.OperationalError("down")))
    assert ctrl_mod.health() == {"status": "ok"}
    with pytest.raises(HTTPException) as exc:
        ctrl_mod.ready()
    assert exc.value.status_code == 503

    status = ctrl_mod.set_override(ctrl_mod.OverrideRequest(profile="performance", duration_minutes=15, reason="demo"))
    assert status["override"]["profile"] == "performance"
    assert ctrl_mod.clear_override()["override"] is None

    updated = ctrl_mod.update_thresholds(ctrl_mod.ThresholdsRequest(low_max_gco2_kwh=140, high_min_gco2_kwh=280, cooldown_seconds=120))
    assert updated["thresholds"] == {"low_max_gco2_kwh": 140.0, "high_min_gco2_kwh": 280.0, "cooldown_seconds": 120}
    with pytest.raises(HTTPException) as bad:
        ctrl_mod.update_thresholds(ctrl_mod.ThresholdsRequest(low_max_gco2_kwh=300, high_min_gco2_kwh=200, cooldown_seconds=60))
    assert bad.value.status_code == 422
    assert "quakeshift_active_profile" in ctrl_mod.metrics().body.decode("utf-8")

    rbac = list(yaml.safe_load_all((REPO_ROOT / "k8s/carbon-controller/rbac.yaml").read_text(encoding="utf-8")))
    role = next(d for d in rbac if d["kind"] == "Role")
    assert set(role["rules"][0]["resourceNames"]) == {"picker-eco", "picker-balanced", "picker-performance"}
    assert "jobs" in role["rules"][1]["resources"]

    deploy_docs = list(yaml.safe_load_all((REPO_ROOT / "k8s/carbon-controller/deployment.yaml").read_text(encoding="utf-8")))
    dep, svc = deploy_docs[0], deploy_docs[1]
    assert dep["spec"]["template"]["spec"]["serviceAccountName"] == "carbon-controller"
    assert svc["spec"]["ports"][0]["port"] == 8002


def test_reconcile_backfill_schedules_launches_and_completes_job():
    fake_k8s = Mock()
    fake_k8s.create_backfill_job.return_value = "backfill-7"
    fake_k8s.get_job_status.return_value = "succeeded"
    c = ctrl_mod.Controller(k8s=fake_k8s, dsn="unused")

    period = {
        "id": 7,
        "period_start": NOW - timedelta(hours=2),
        "period_end": NOW - timedelta(hours=1),
        "retention_deadline": NOW + timedelta(days=6),
        "job_name": "backfill-7",
    }

    # Tick 1: pending period gets scheduled in clean slot and launched immediately when grid is low.
    conn1 = Mock()
    conn1.execute.return_value.fetchone.side_effect = [None, period, period]
    forecast = [{"timestamp": (NOW + timedelta(hours=1)).isoformat(), "intensity_gco2_kwh": 90.0}]
    c.reconcile_backfill(conn1, forecast, intensity=100.0, lag=0, now=NOW)
    fake_k8s.create_backfill_job.assert_called_once()

    # Tick 2: running Job succeeds -> marked done with events_added / events_updated counts.
    conn2 = Mock()
    conn2.execute.return_value.fetchone.side_effect = [period, {"added": 1, "updated": 2}]
    c.reconcile_backfill(conn2, forecast, intensity=100.0, lag=0, now=NOW + timedelta(minutes=5))
    done_sql = [call.args[0] for call in conn2.execute.call_args_list if "status = 'done'" in call.args[0]]
    assert len(done_sql) == 1

    # Tick 3: Job failed after its Kubernetes retries -> period marked failed instead of queued again.
    fake_k8s.get_job_status.return_value = "failed"
    conn3 = Mock()
    conn3.execute.return_value.fetchone.return_value = period
    c.reconcile_backfill(conn3, forecast, intensity=100.0, lag=0, now=NOW + timedelta(minutes=10))
    assert conn3.execute.call_args_list[-1].args[1] == ("failed", 7)


def test_job_status_reads_job_conditions():
    k8s = K8sClient(token="unused")
    # restartPolicy OnFailure: a failed Job reports failed=1 with a Failed condition.
    k8s._request = Mock(return_value={"status": {"failed": 1, "conditions": [{"type": "Failed", "status": "True"}]}})
    assert k8s.get_job_status("backfill-15") == "failed"
    k8s._request.return_value = {"status": {"succeeded": 1, "conditions": [{"type": "Complete", "status": "True"}]}}
    assert k8s.get_job_status("backfill-15") == "succeeded"
    k8s._request.return_value = {"status": {"active": 1}}
    assert k8s.get_job_status("backfill-15") == "running"


def test_short_eco_period_is_not_queued_for_backfill():
    fake_k8s = Mock()
    fake_k8s.wait_deployment_ready.return_value = True
    c = ctrl_mod.Controller(k8s=fake_k8s, dsn="unused")
    c.current_profile, c.eco_started_at = "eco", NOW

    # Controller restarted during eco and switched away 45 microseconds later.
    conn = Mock()
    assert c.switch_profile("balanced", 1, 200.0, 0, "carbon_band:balanced", NOW + timedelta(microseconds=45), conn)
    assert not any("backfill_periods" in call.args[0] for call in conn.execute.call_args_list)

    # A real eco period is still queued.
    c.switch_profile("eco", 1, 350.0, 0, "carbon_band:eco", NOW + timedelta(minutes=1), conn)
    c.switch_profile("balanced", 1, 200.0, 0, "carbon_band:balanced", NOW + timedelta(minutes=3), conn)
    assert sum("backfill_periods" in call.args[0] for call in conn.execute.call_args_list) == 1


def test_override_does_not_block_during_slow_profile_switch(monkeypatch):
    entered, release = threading.Event(), threading.Event()
    fake_k8s = Mock()

    def slow_wait(*_args, **_kwargs):
        entered.set()
        release.wait(5)
        return True

    fake_k8s.wait_deployment_ready.side_effect = slow_wait
    c = ctrl_mod.Controller(k8s=fake_k8s, dsn="unused")
    fake_conn = Mock()
    fake_conn.__enter__ = Mock(return_value=fake_conn)
    fake_conn.__exit__ = Mock(return_value=False)
    fake_conn.execute.return_value.fetchone.return_value = None
    monkeypatch.setattr(c, "_connect", Mock(return_value=fake_conn))
    monkeypatch.setattr(c, "query_kafka_lag", Mock(return_value=0))
    monkeypatch.setattr(ctrl_mod, "_fetch_json", Mock(side_effect=[{"intensity_gco2_kwh": 90.0}, {"points": []}]))

    worker = threading.Thread(target=c.reconcile_once, args=(NOW,))
    worker.start()
    assert entered.wait(2)
    t0 = time.monotonic()
    with c.lock:
        c.override = OverrideState("eco", NOW + timedelta(minutes=10), "fast")
    assert time.monotonic() - t0 < 0.2
    release.set()
    worker.join(timeout=2)
    assert not worker.is_alive()
