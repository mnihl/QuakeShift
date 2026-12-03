"""Tests for ingestor probes/metrics/publishing and k8s/pickers manifests."""

import json
import threading
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest
import yaml

from ingestor import send as ingestor_send

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_ingestor_probe_server():
    ready = threading.Event()
    server = ingestor_send.start_probe_server(0, ready)
    port = server.server_address[1]
    try:
        with urlopen(f"http://127.0.0.1:{port}/health") as r:
            assert r.status == 200
        with pytest.raises(HTTPError) as exc:
            urlopen(f"http://127.0.0.1:{port}/ready")
        assert exc.value.code == 503
        ready.set()
        with urlopen(f"http://127.0.0.1:{port}/ready") as r:
            assert r.status == 200
        with urlopen(f"http://127.0.0.1:{port}/metrics") as r:
            assert "quakeshift_windows_ingested_total" in r.read().decode("utf-8")
        with urlopen(f"http://127.0.0.1:{port}/status") as r:
            status = json.loads(r.read().decode("utf-8"))
            assert status["running"] is False and isinstance(status["available_clips"], list)
    finally:
        server.shutdown()


def test_send_replay_publishes_headers_and_honors_stop_event(monkeypatch):
    windows = [
        {
            "window_id": "IV.ATVO:2023-03-09T19:07:06Z",
            "station": "IV.ATVO",
            "sample_rate_hz": 100,
            "window_start": "2023-03-09T19:07:06Z",
            "window_end": "2023-03-09T19:07:06Z",
            "channels": {"Z": [0.0], "N": [0.0], "E": [0.0]},
        },
        {
            "window_id": "IV.ATMI:2023-03-09T19:07:16Z",
            "station": "IV.ATMI",
            "sample_rate_hz": 100,
            "window_start": "2023-03-09T19:07:16Z",
            "window_end": "2023-03-09T19:09:06Z",
            "channels": {"Z": [0.0], "N": [0.0], "E": [0.0]},
        },
    ]
    monkeypatch.setattr(ingestor_send, "replay_windows", lambda _clip: iter(windows))

    sent, flushed, stop = [], [], threading.Event()

    class Producer:
        def poll(self, _timeout):
            return 0

        def produce(self, topic, *, key, value, headers=None, on_delivery=None):
            sent.append({"topic": topic, "key": key, "value": json.loads(value), "headers": headers})
            stop.set()

        def flush(self, _timeout):
            flushed.append(True)
            return 0

    assert ingestor_send.send_replay("umbertide", "unused:9092", producer=Producer(), stop_event=stop) == 1
    assert flushed and sent[0]["topic"] == "waveforms" and sent[0]["key"] == "IV.ATVO"
    assert sent[0]["headers"]["t_ingested"] == sent[0]["value"]["ingested_at"]
    assert isinstance(sent[0]["value"]["replay_offset_s"], float)


def test_k8s_pickers_manifests_match_contracts():
    k8s_dir = REPO_ROOT / "k8s" / "pickers"
    docs = [doc for path in sorted(k8s_dir.glob("*.yaml")) for doc in yaml.safe_load_all(path.read_text(encoding="utf-8"))]
    by_name = {doc["metadata"]["name"]: doc for doc in docs}
    assert set(by_name) == {"picker-config", "ingestor", "picker-eco", "picker-balanced", "picker-performance"}

    assert by_name["picker-config"]["data"]["CORE_STATIONS"] == "IV.ATVO,IV.ATMI,IV.ATFO,OE.SQTA,OE.MOTA,OE.WATA,OE.FETA"
    assert by_name["picker-balanced"]["spec"]["replicas"] == 1
    assert by_name["picker-eco"]["spec"]["replicas"] == 0
    assert by_name["picker-performance"]["spec"]["replicas"] == 0

    for profile in ("eco", "balanced", "performance"):
        dep = by_name[f"picker-{profile}"]
        pod_meta = dep["spec"]["template"]["metadata"]
        container = dep["spec"]["template"]["spec"]["containers"][0]
        assert dep["metadata"]["namespace"] == "quakeshift"
        assert pod_meta["labels"]["app.kubernetes.io/component"] == "picker"
        assert pod_meta["labels"]["quakeshift/profile"] == profile
        assert pod_meta["annotations"]["prometheus.io/scrape"] == "true"
        assert container["readinessProbe"]["httpGet"]["path"] == "/ready"
        assert container["livenessProbe"]["httpGet"]["path"] == "/health"
        assert {"cpu", "memory"}.issubset(container["resources"]["limits"])

    job = yaml.safe_load((k8s_dir / "templates" / "backfill-job.yaml").read_text(encoding="utf-8"))
    assert job["kind"] == "Job" and job["metadata"]["labels"]["app.kubernetes.io/component"] == "backfill"
    env_names = {e["name"] for e in job["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert {"KAFKA_BOOTSTRAP", "PICKER_MODE", "BACKFILL_START", "BACKFILL_END"}.issubset(env_names)
