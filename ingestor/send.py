"""Replay a recording into Kafka at its original speed.

Local one-shot: python -m ingestor.send [umbertide|tyrol]
Kubernetes pod: INGESTOR_SERVE=true KAFKA_BOOTSTRAP=kafka.quakeshift.svc:9092 python -m ingestor.send
"""

import argparse
import json
import os
import signal
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka import Producer
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from scripts.download_replay import CLIPS

from .replay import replay_windows

WINDOWS_INGESTED = Counter(
    "quakeshift_windows_ingested_total", "Waveform windows published to Kafka.", ("clip", "station"),
)


def utc_now_ms():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log_json(**fields):
    print(json.dumps({"timestamp": utc_now_ms(), "service": "ingestor", "profile": "none", **fields}, separators=(",", ":")), flush=True)


def start_probe_server(port, ready_event):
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


def _make_producer(bootstrap):
    producer = Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "ingestor",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "message.timeout.ms": 15000,
    })
    if "waveforms" not in producer.list_topics(timeout=10).topics:
        raise RuntimeError("The Kafka topic 'waveforms' is missing. Run the topic setup first.")
    return producer


def send_replay(clip, bootstrap, *, producer=None, stop_event=None):
    producer = producer or _make_producer(bootstrap)
    failures = []

    def check_delivery(error, message):
        if error is not None:
            failures.append(f"{message.key().decode()}: {error}")

    clip_start = datetime.fromisoformat(CLIPS[clip]["start_time"]).replace(tzinfo=timezone.utc)
    replay_start = time.monotonic()
    replay_offset = time.time() - clip_start.timestamp()
    log_json(event="replay_started", clip=clip, replay_offset_s=replay_offset)
    count = 0

    for window in replay_windows(clip):
        if stop_event and stop_event.is_set():
            break
        wait_seconds = replay_start + (datetime.fromisoformat(window["window_end"]) - clip_start).total_seconds() - time.monotonic()
        if wait_seconds > 0:
            if stop_event:
                if stop_event.wait(wait_seconds):
                    break
            else:
                time.sleep(wait_seconds)
        producer.poll(0)
        if failures:
            raise RuntimeError(f"Kafka delivery failed for {failures[0]}")

        ingested_at = utc_now_ms()
        window["ingested_at"] = ingested_at
        window["replay_offset_s"] = replay_offset
        producer.produce(
            "waveforms",
            key=window["station"],
            value=json.dumps(window, separators=(",", ":"), allow_nan=False),
            headers={"t_ingested": ingested_at},
            on_delivery=check_delivery,
        )
        WINDOWS_INGESTED.labels(clip, window["station"]).inc()
        log_json(window_id=window["window_id"], clip=clip, station=window["station"])
        count += 1

    pending = producer.flush(15)
    if failures:
        raise RuntimeError(f"Kafka delivery failed for {failures[0]}")
    if pending:
        raise RuntimeError(f"Kafka did not acknowledge {pending} waveform windows")
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("clip", choices=CLIPS, nargs="?", default=os.environ.get("REPLAY_CLIP", "umbertide"))
    parser.add_argument("--serve", action="store_true", default=os.environ.get("INGESTOR_SERVE", "").lower() == "true")
    parser.add_argument("--loop", action="store_true", default=os.environ.get("REPLAY_LOOP", "").lower() == "true")
    args = parser.parse_args()
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

    if not args.serve:
        log_json(event="start", clip=args.clip, kafka=bootstrap)
        log_json(event="done", clip=args.clip, windows=send_replay(args.clip, bootstrap))
        return

    ready_event, stop_event = threading.Event(), threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop_event.set())

    server = start_probe_server(int(os.environ.get("METRICS_PORT", "9100")), ready_event)
    try:
        producer = _make_producer(bootstrap)
        ready_event.set()
        log_json(event="ready", clip=args.clip, kafka=bootstrap, loop=args.loop)
        while not stop_event.is_set():
            count = send_replay(args.clip, bootstrap, producer=producer, stop_event=stop_event)
            log_json(event="replay_complete", clip=args.clip, windows=count)
            if not args.loop or stop_event.wait(10):
                break
        stop_event.wait()
    finally:
        ready_event.clear()
        server.shutdown()


if __name__ == "__main__":
    main()
