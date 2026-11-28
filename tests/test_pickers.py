"""Tests for picker profiles (eco, balanced, performance), Kafka worker, and backfill filtering."""

import json
import threading
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest
from obspy import UTCDateTime

from associator.association import event_picks, merge_picks
from ingestor.replay import replay_windows
from pickers.profiles import EcoPicker, MODELS, SeisBenchPicker, build_stream, create_picker, format_utc_ms
from pickers.worker import process_window_message, start_probe_server, window_overlaps_period

REQUIRED_PICK_KEYS = {
    "pick_id", "window_id", "station", "phase", "pick_time",
    "probability", "profile", "model_version", "source", "ingested_at", "picked_at",
}


class FakeProducer:
    def __init__(self):
        self.sent = []
        self.flushed = 0

    def produce(self, topic, *, key, value, headers, on_delivery):
        self.sent.append({"topic": topic, "key": key, "value": json.loads(value), "headers": headers})
        on_delivery(None, None)

    def flush(self, timeout=15):
        self.flushed += 1
        return 0


def _window(station="IV.ATVO", peak=0.0):
    z = [0.0] * 6000
    if peak:
        z[3500:3650] = [peak] * 150
    return {
        "window_id": f"{station}:2023-03-09T19:07:16Z",
        "station": station,
        "sample_rate_hz": 100,
        "window_start": "2023-03-09T19:07:16Z",
        "window_end": "2023-03-09T19:08:16Z",
        "channels": {"Z": z, "N": [0.0] * 6000, "E": [0.0] * 6000},
        "ingested_at": "2026-11-26T20:00:00.120Z",
        "replay_offset_s": 500.0,
    }


def _fake_model(*raw_picks):
    return SimpleNamespace(classify=lambda _stream: SimpleNamespace(picks=list(raw_picks)))


def test_format_utc_ms_and_build_stream():
    assert format_utc_ms("2023-03-09T19:08:09.9996Z") == "2023-03-09T19:08:10.000Z"
    stream = build_stream(_window())
    assert [tr.stats.channel for tr in stream] == ["HHZ", "HHN", "HHE"]
    assert all(tr.stats.sampling_rate == 100.0 and len(tr.data) == 6000 for tr in stream)


def test_pick_window_formats_contracts_schema_and_versions():
    model = _fake_model(
        SimpleNamespace(phase="S", peak_time=UTCDateTime("2023-03-09T19:08:11.25Z"), peak_value=0.84216),
        SimpleNamespace(phase="P", peak_time=UTCDateTime("2023-03-09T19:08:08.53Z"), peak_value=0.91344),
        SimpleNamespace(phase="P", peak_time=UTCDateTime("2023-03-09T19:08:16.00Z"), peak_value=0.99),  # exclusive end
    )
    balanced = SeisBenchPicker("PhaseNet", "balanced", model=model)
    picks = balanced.pick_window(_window(), picked_at="2026-11-26T20:00:01.450Z")
    assert [p["phase"] for p in picks] == ["P", "S"]
    assert all(set(p) == REQUIRED_PICK_KEYS for p in picks)
    assert picks[0]["pick_id"] == "IV.ATVO:P:2023-03-09T19:08:08.530Z:balanced"
    assert picks[0]["model_version"] == MODELS["PhaseNet"]
    assert picks[0]["probability"] == 0.9134

    backfill = SeisBenchPicker("EQTransformer", "performance", source="backfill", model=model)
    bf_picks = backfill.pick_window(_window())
    assert bf_picks[0]["model_version"] == MODELS["EQTransformer"]
    assert bf_picks[0]["source"] == "backfill"


def test_eco_picker_filters_stations_and_gates_with_stalta():
    calls = 0

    def classify(_stream):
        nonlocal calls
        calls += 1
        return SimpleNamespace(picks=[SimpleNamespace(phase="P", peak_time=UTCDateTime("2023-03-09T19:08:08.7Z"), peak_value=0.9)])

    eco = EcoPicker(
        core_stations="IV.ATVO,IV.ATMI,IV.ATFO",
        threshold=5.0,
        phasenet=SeisBenchPicker("PhaseNet", "eco", model=SimpleNamespace(classify=classify)),
    )
    assert eco.pick_window(_window("IV.APEC", peak=100.0)) == []  # non-core skipped
    assert eco.pick_window(_window("IV.ATVO", peak=0.0)) == []    # quiet skipped
    assert calls == 0

    picks = eco.pick_window(_window("IV.ATVO", peak=100.0))
    assert calls == 1 and len(picks) == 1 and picks[0]["profile"] == "eco"


def test_process_window_message_and_backfill_overlap():
    model = _fake_model(SimpleNamespace(phase="P", peak_time=UTCDateTime("2023-03-09T19:08:08.7Z"), peak_value=0.92))
    picker = SeisBenchPicker("PhaseNet", "balanced", model=model)
    producer = FakeProducer()

    picks = process_window_message(_window(), picker, producer, source="live")
    assert len(picks) == 1 and producer.flushed == 1
    sent = producer.sent[0]
    assert sent["topic"] == "picks" and sent["key"] == "IV.ATVO"
    assert sent["headers"]["t_ingested"] == "2026-11-26T20:00:00.120Z"
    assert sent["headers"]["replay_offset_s"] == "500.0"
    assert "t_picked" in sent["headers"]

    w = _window()
    assert window_overlaps_period(w, UTCDateTime("2023-03-09T19:08:00Z"), UTCDateTime("2023-03-09T19:09:00Z"))
    assert not window_overlaps_period(w, UTCDateTime("2023-03-09T19:08:16Z"), UTCDateTime("2023-03-09T19:09:00Z"))


def test_picker_probe_server():
    ready = threading.Event()
    server = start_probe_server(0, ready)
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
            body = r.read().decode("utf-8")
            assert "quakeshift_picks_total" in body and "quakeshift_pipeline_latency_seconds" in body
    finally:
        server.shutdown()


@pytest.mark.skipif(
    not (Path(__file__).resolve().parents[1] / "data/raw/umbertide_20230309.mseed").exists(),
    reason="Run python scripts/download_replay.py first",
)
@pytest.mark.parametrize("profile", ["eco", "balanced", "performance"])
def test_all_profiles_trigger_associator_on_umbertide(profile):
    picker = create_picker(profile, core_stations="IV.ATVO,IV.ATMI,IV.ATFO")
    all_picks = [p for w in replay_windows("umbertide") for p in picker.pick_window(w)]
    assert all(set(p) == REQUIRED_PICK_KEYS for p in all_picks)

    unique = merge_picks(all_picks)
    best = max((event_picks(unique, p) for p in unique if p["phase"] == "P"), key=len, default=[])
    p_stations = {p["station"] for p in best if p["phase"] == "P"}
    assert {"IV.ATVO", "IV.ATMI", "IV.ATFO"}.issubset(p_stations)
