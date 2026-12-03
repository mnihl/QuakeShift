"""Kafka live picker worker, backfill Job runner, and /health /ready /metrics server.

Live mode:     PICKER_PROFILE=balanced KAFKA_BOOTSTRAP=localhost:19092 python -m pickers.worker
Backfill mode: BACKFILL_START=... BACKFILL_END=... python -m pickers.worker --mode backfill
"""

import argparse
import json
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from obspy import UTCDateTime
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from pickers.profiles import create_picker, format_utc_ms

LATENCY_BUCKETS = (1, 2, 5, 10, 15, 20, 30, 45, 60, 90, 120)
PICKS_TOTAL = Counter(
    "quakeshift_picks_total", "Total seismic wave picks produced.",
    ("station", "phase", "profile", "source"),
)
PICK_CONFIDENCE = Histogram(
    "quakeshift_pick_confidence", "Picker confidence score distribution.",
    ("phase", "profile"), buckets=(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0),
)
STAGE_LATENCY = Histogram(
    "quakeshift_pipeline_latency_seconds", "Pipeline latency seconds by stage and profile.",
    ("stage", "profile"), buckets=LATENCY_BUCKETS,
)


def log_json(service, profile, **fields):
    record = {"timestamp": format_utc_ms(UTCDateTime()), "service": service, "profile": profile, **fields}
    print(json.dumps(record, separators=(",", ":")), flush=True)


def start_probe_server(port, ready_event):
    """Serve /health, /ready, and /metrics on `port` in a background daemon thread."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            ctype = "application/json"
            if self.path == "/health":
                code, body = 200, b'{"status":"ok"}'
            elif self.path == "/ready":
                code, body = (200, b'{"status":"ready"}') if ready_event.is_set() else (503, b'{"status":"not ready"}')
            elif self.path == "/metrics":
                code, body, ctype = 200, generate_latest(), CONTENT_TYPE_LATEST
            else:
                code, body = 404, b'{"error":"not found"}'
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def process_window_message(
    window, picker, producer, *, source="live", picks_topic="picks", period_start=None, period_end=None,
    backfill_period_id=None,
):
    """Run picker on one `waveforms` window dict, produce picks to Kafka, flush, and record metrics."""
    if window.get("ingested_at"):
        queue_s = max(0.0, time.time() - UTCDateTime(window["ingested_at"]).timestamp)
        STAGE_LATENCY.labels("queue", picker.profile).observe(queue_s)

    t0 = time.perf_counter()
    picks = picker.pick_window(window, source=source)
    STAGE_LATENCY.labels("inference", picker.profile).observe(time.perf_counter() - t0)
    if period_start is not None and period_end is not None:
        picks = [p for p in picks if period_start <= UTCDateTime(p["pick_time"]) < period_end]

    failures = []
    replay_offset = str(float(window.get("replay_offset_s", 0.0)))
    for pick in picks:
        if backfill_period_id is not None:
            pick["backfill_period_id"] = backfill_period_id
        producer.produce(
            picks_topic,
            key=pick["station"],
            value=json.dumps(pick, separators=(",", ":"), allow_nan=False),
            headers={
                "t_ingested": pick["ingested_at"],
                "t_picked": pick["picked_at"],
                "replay_offset_s": replay_offset,
            },
            on_delivery=lambda err, _: failures.append(str(err)) if err is not None else None,
        )

    if picks:
        pending = producer.flush(15)
        if failures:
            raise RuntimeError(f"Kafka pick delivery failed: {failures[0]}")
        if pending:
            raise RuntimeError(f"Kafka did not acknowledge {pending} pick message(s)")
        for pick in picks:
            PICKS_TOTAL.labels(pick["station"], pick["phase"], pick["profile"], pick["source"]).inc()
            PICK_CONFIDENCE.labels(pick["phase"], pick["profile"]).observe(float(pick["probability"]))

    log_json(
        "backfill-job" if source == "backfill" else f"picker-{picker.profile}",
        picker.profile,
        window_id=window["window_id"],
        picks=len(picks),
        source=source,
    )
    return picks


def window_overlaps_period(window, period_start, period_end):
    """Return True if the recorded waveform window overlaps [period_start, period_end)."""
    return UTCDateTime(window["window_end"]) > period_start and UTCDateTime(window["window_start"]) < period_end


def _make_kafka_clients(bootstrap, group_id, client_id):
    from confluent_kafka import Consumer, Producer

    producer = Producer({
        "bootstrap.servers": bootstrap,
        "client.id": client_id,
        "enable.idempotence": True,
        "message.timeout.ms": 15000,
    })
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    return consumer, producer


def run_live(bootstrap, profile, *, ready_event, stop_event):
    picker = create_picker(profile, source="live")
    consumer, producer = _make_kafka_clients(bootstrap, "live-pickers", f"picker-{profile}")
    if "waveforms" not in producer.list_topics(timeout=10).topics:
        raise RuntimeError("Kafka topic 'waveforms' is missing.")
    consumer.subscribe(["waveforms"])
    ready_event.set()
    log_json(f"picker-{profile}", profile, event="ready", kafka=bootstrap)

    try:
        while not stop_event.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(f"Kafka consumer error: {msg.error()}")
            process_window_message(json.loads(msg.value()), picker, producer, source="live")
            consumer.commit(message=msg, asynchronous=False)
    finally:
        ready_event.clear()
        consumer.close()
        producer.flush(10)


def _drain_backfill(consumer, producer, picker, targets, period_start, period_end, *,
                    period_id=None, max_empty_polls=15):
    total_picks, empty_polls = 0, 0
    while targets:
        msg = consumer.poll(1.0)
        if msg is None:
            empty_polls += 1
            if empty_polls >= max_empty_polls:
                raise RuntimeError(
                    f"Backfill stopped after {max_empty_polls} empty polls with unfinished partitions: {sorted(targets)}"
                )
            continue
        empty_polls = 0
        if msg.error():
            raise RuntimeError(f"Kafka backfill consumer error: {msg.error()}")
        window = json.loads(msg.value())
        # Controller periods follow the replay clock. Waveforms and picks keep their recorded time.
        offset = float(window.get("replay_offset_s", 0)) if period_id is not None else 0
        start, end = period_start - offset, period_end - offset
        if window_overlaps_period(window, start, end):
            total_picks += len(
                process_window_message(
                    window, picker, producer, source="backfill",
                    period_start=start, period_end=end, backfill_period_id=period_id,
                )
            )
        consumer.commit(message=msg, asynchronous=False)
        pid = msg.partition()
        if pid in targets and msg.offset() + 1 >= targets[pid]:
            del targets[pid]
    return total_picks


def run_backfill(bootstrap, start_iso, end_iso, *, ready_event, period_id=None, max_empty_polls=15):
    from confluent_kafka import TopicPartition

    period_start, period_end = UTCDateTime(start_iso), UTCDateTime(end_iso)
    if period_end <= period_start:
        raise ValueError("BACKFILL_END must be later than BACKFILL_START.")
    picker = create_picker("performance", source="backfill")
    consumer, producer = _make_kafka_clients(bootstrap, "backfill", "backfill-job")
    meta = consumer.list_topics("waveforms", timeout=10)
    if "waveforms" not in meta.topics:
        raise RuntimeError("Kafka topic 'waveforms' is missing.")

    start_ms = int(period_start.timestamp * 1000)
    targets, assignments = {}, []
    for pid in meta.topics["waveforms"].partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition("waveforms", pid), timeout=10)
        if high <= low:
            continue
        targets[pid] = high
        # Seek to BACKFILL_START by broker time when available; fall back to `low` for historical replays.
        looked_up = consumer.offsets_for_times([TopicPartition("waveforms", pid, start_ms)], timeout=10)[0]
        start_offset = looked_up.offset if low <= looked_up.offset < high else low
        assignments.append(TopicPartition("waveforms", pid, start_offset))

    ready_event.set()
    if not assignments:
        consumer.close()
        return 0

    consumer.assign(assignments)
    try:
        return _drain_backfill(
            consumer, producer, picker, targets, period_start, period_end,
            period_id=period_id, max_empty_polls=max_empty_polls,
        )
    finally:
        ready_event.clear()
        consumer.close()
        producer.flush(10)


def main():
    parser = argparse.ArgumentParser(description="Run QuakeShift live picker worker or backfill job.")
    parser.add_argument("--mode", choices=("live", "backfill"), default=os.environ.get("PICKER_MODE", "live"))
    parser.add_argument("--profile", default=os.environ.get("PICKER_PROFILE", "balanced"))
    parser.add_argument("--start", default=os.environ.get("BACKFILL_START"))
    parser.add_argument("--end", default=os.environ.get("BACKFILL_END"))
    parser.add_argument("--period-id", type=int, default=os.environ.get("BACKFILL_PERIOD_ID"))
    args = parser.parse_args()

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
    metrics_port = int(os.environ.get("METRICS_PORT", "9100"))
    ready_event, stop_event = threading.Event(), threading.Event()
    server = start_probe_server(metrics_port, ready_event)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop_event.set())

    try:
        if args.mode == "backfill":
            if not args.start or not args.end:
                raise SystemExit("Backfill mode requires BACKFILL_START and BACKFILL_END (or --start/--end).")
            total = run_backfill(bootstrap, args.start, args.end, ready_event=ready_event, period_id=args.period_id)
            log_json("backfill-job", "performance", event="done", total_picks=total)
        else:
            run_live(bootstrap, args.profile, ready_event=ready_event, stop_event=stop_event)
    finally:
        server.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
