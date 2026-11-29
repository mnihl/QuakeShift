"""Tests for picker profiles (eco, balanced, performance), Kafka worker, and backfill filtering."""

import json
import threading
from csv import DictReader
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest
from obspy import UTCDateTime

from associator.association import event_picks, merge_picks
from ingestor.replay import replay_windows
from pickers.profiles import EcoPicker, MODELS, SeisBenchPicker, build_stream, create_picker, format_utc_ms
from pickers.worker import _drain_backfill, process_window_message, start_probe_server, window_overlaps_period

REPO_ROOT = Path(__file__).resolve().parents[1]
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


def test_process_window_message_and_backfill_filtering():
    model = _fake_model(
        SimpleNamespace(phase="P", peak_time=UTCDateTime("2023-03-09T19:07:40.0Z"), peak_value=0.90),  # before period
        SimpleNamespace(phase="P", peak_time=UTCDateTime("2023-03-09T19:08:08.7Z"), peak_value=0.92),  # inside period
    )
    picker = SeisBenchPicker("PhaseNet", "balanced", model=model)
    producer = FakeProducer()

    picks = process_window_message(_window(), picker, producer, source="live")
    assert len(picks) == 2 and producer.flushed == 1
    sent = producer.sent[1]
    assert sent["topic"] == "picks" and sent["key"] == "IV.ATVO"
    assert sent["headers"]["t_ingested"] == "2026-11-26T20:00:00.120Z"
    assert sent["headers"]["replay_offset_s"] == "500.0"
    assert "t_picked" in sent["headers"]

    # Backfill filters picks by arrival time to [period_start, period_end) before producing.
    bf_producer = FakeProducer()
    period_start, period_end = UTCDateTime("2023-03-09T19:08:00Z"), UTCDateTime("2023-03-09T19:08:30Z")
    bf_picks = process_window_message(
        _window(), picker, bf_producer, source="backfill", period_start=period_start, period_end=period_end,
    )
    assert len(bf_picks) == 1 and len(bf_producer.sent) == 1
    assert bf_picks[0]["pick_time"] == "2023-03-09T19:08:08.700Z"

    w = _window()
    assert window_overlaps_period(w, period_start, UTCDateTime("2023-03-09T19:09:00Z"))
    assert not window_overlaps_period(w, UTCDateTime("2023-03-09T19:08:16Z"), UTCDateTime("2023-03-09T19:09:00Z"))


def test_drain_backfill_retries_empty_polls_and_fails_if_unfinished():
    class FakeMsg:
        def __init__(self, payload, partition, offset):
            self._payload, self._p, self._o = json.dumps(payload).encode(), partition, offset
        def error(self): return None
        def value(self): return self._payload
        def partition(self): return self._p
        def offset(self): return self._o

    class FakeConsumer:
        def __init__(self, polls):
            self._polls = iter(polls)
            self.committed = []
        def poll(self, _timeout):
            return next(self._polls, None)
        def commit(self, *, message, asynchronous=False):
            self.committed.append((message.partition(), message.offset()))

    model = _fake_model(SimpleNamespace(phase="P", peak_time=UTCDateTime("2023-03-09T19:08:08.7Z"), peak_value=0.95))
    picker = SeisBenchPicker("EQTransformer", "performance", source="backfill", model=model)
    start, end = UTCDateTime("2023-03-09T19:08:00Z"), UTCDateTime("2023-03-09T19:08:30Z")

    # Transient empty polls succeed once the remaining partition reaches its target offset.
    consumer = FakeConsumer([None, None, FakeMsg(_window(), 0, 0)])
    total = _drain_backfill(consumer, FakeProducer(), picker, {0: 1}, start, end, max_empty_polls=3)
    assert total == 1 and consumer.committed == [(0, 0)]

    controller = FakeConsumer([FakeMsg(_window(), 0, 0)])
    producer = FakeProducer()
    total = _drain_backfill(controller, producer, picker, {0: 1}, start + 500, end + 500, period_id=7)
    assert total == 1 and controller.committed == [(0, 0)]
    pick = producer.sent[0]["value"]
    assert (pick["pick_time"], pick["backfill_period_id"]) == ("2023-03-09T19:08:08.700Z", 7)

    # Exceeding max_empty_polls while partitions remain unfinished must fail instead of returning success.
    stalled = FakeConsumer([None, None, None])
    with pytest.raises(RuntimeError, match="unfinished partitions"):
        _drain_backfill(stalled, FakeProducer(), picker, {0: 2}, start, end, max_empty_polls=3)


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
    not (REPO_ROOT / "data/raw/umbertide_20230309.mseed").exists(),
    reason="Run python scripts/download_replay.py first",
)
@pytest.mark.parametrize("profile", ["eco", "balanced", "performance"])
def test_all_profiles_trigger_associator_on_umbertide(profile):
    with (REPO_ROOT / "data/replay/emsc_reference.csv").open(encoding="utf-8", newline="") as file:
        event = next(row for row in DictReader(file) if row["event_id"] == "20230309_0000266")
    origin = UTCDateTime(event["origin_time_utc"])

    picker = create_picker(profile, core_stations="IV.ATVO,IV.ATMI,IV.ATFO")
    all_picks = [p for w in replay_windows("umbertide") for p in picker.pick_window(w)]
    assert all(set(p) == REQUIRED_PICK_KEYS for p in all_picks)

    nearby = merge_picks([
        pick for pick in all_picks
        if pick["phase"] == "P" and 0 <= UTCDateTime(pick["pick_time"]) - origin <= 10
    ])
    best = max((event_picks(nearby, pick) for pick in nearby), key=len, default=[])
    missing = {"IV.ATVO", "IV.ATMI", "IV.ATFO"} - {pick["station"] for pick in best}
    assert not missing, f"{profile} missed P picks near the catalogue time at {sorted(missing)}"
