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

from .replay import RAW_DATA, clip_preview, replay_windows

WINDOWS_INGESTED = Counter(
    "quakeshift_windows_ingested_total", "Waveform windows published to Kafka.", ("clip", "station"),
)


def utc_now_ms():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log_json(**fields):
    print(json.dumps({"timestamp": utc_now_ms(), "service": "ingestor", "profile": "none", **fields}, separators=(",", ":")), flush=True)


def available_clips():
    return [name for name, spec in CLIPS.items() if (RAW_DATA / spec["filename"]).exists()]


class ReplayController:
    """Tracks replay state and lets operators start a new replay over HTTP in serve mode."""

    def __init__(self, bootstrap, default_clip, *, producer=None, stop_event=None):
        self.bootstrap = bootstrap
        self.default_clip = default_clip
        self.producer = producer
        self.stop_event = stop_event
        self.lock = threading.Lock()
        self.running = False
        self.clip = default_clip
        self.windows_sent = 0
        self.started_at = None
        self.completed_at = None
        self.last_error = None
        self.preview = {}  # Whole-recording ground motion; the console reveals it as the replay plays.

    def on_window(self, count):
        with self.lock:
            self.windows_sent = count

    def snapshot(self):
        with self.lock:
            return {
                "running": self.running,
                "clip": self.clip,
                "windows_sent": self.windows_sent,
                "started_at": self.started_at,
                "completed_at": self.completed_at,
                "last_error": self.last_error,
                "available_clips": available_clips(),
                "clip_start": CLIPS[self.clip]["start_time"] + "Z",
                "clip_seconds": int((datetime.fromisoformat(CLIPS[self.clip]["end_time"]) - datetime.fromisoformat(CLIPS[self.clip]["start_time"])).total_seconds()),
                "preview": self.preview,
            }

    def run_sync(self, clip):
        with self.lock:
            if self.running:
                return False, "A replay is already running"
            self.running = True
            self.clip = clip
            self.windows_sent = 0
            self.started_at = utc_now_ms()
            self.last_error = None
            self.preview = {}
        try:
            preview = clip_preview(clip)
            with self.lock:
                self.preview = preview
            count = send_replay(
                clip, self.bootstrap, producer=self.producer, stop_event=self.stop_event, on_window=self.on_window,
            )
            with self.lock:
                self.windows_sent = count
                self.completed_at = utc_now_ms()
            log_json(event="replay_complete", clip=clip, windows=count)
            return True, count
        except Exception as error:
            with self.lock:
                self.last_error = str(error)
            log_json(event="replay_error", clip=clip, error=str(error))
            raise
        finally:
            with self.lock:
                self.running = False

    def trigger(self, clip=None):
        target = (clip or self.default_clip).strip()
        avail = available_clips()
        if target not in CLIPS:
            return 400, {"detail": f"Unknown clip {target!r}"}
        if target not in avail:
            return 400, {"detail": f"Clip {target!r} is not downloaded in this ingestor image (available: {avail})"}
        with self.lock:
            if self.running:
                return 409, {"detail": f"Replay {self.clip!r} is already running", **self._unlocked_snapshot(avail)}
            self.running = True
            self.clip = target
            self.windows_sent = 0
            self.started_at = utc_now_ms()
            self.last_error = None
            self.preview = {}

        def _worker():
            try:
                preview = clip_preview(target)
                with self.lock:
                    self.preview = preview
                count = send_replay(
                    target, self.bootstrap, producer=self.producer, stop_event=self.stop_event, on_window=self.on_window,
                )
                with self.lock:
                    self.windows_sent = count
                    self.completed_at = utc_now_ms()
                log_json(event="replay_complete", clip=target, windows=count)
            except Exception as error:
                with self.lock:
                    self.last_error = str(error)
                log_json(event="replay_error", clip=target, error=str(error))
            finally:
                with self.lock:
                    self.running = False

        threading.Thread(target=_worker, daemon=True).start()
        return 202, self.snapshot()

    def _unlocked_snapshot(self, avail):
        return {
            "running": self.running,
            "clip": self.clip,
            "windows_sent": self.windows_sent,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "last_error": self.last_error,
            "available_clips": avail,
        }


def start_probe_server(port, ready_event, replay_controller=None):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, code, body, ctype="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/health":
                self._send(200, b'{"status":"ok"}')
            elif self.path == "/ready":
                self._send(200 if ready_event.is_set() else 503, b'{"status":"ready"}' if ready_event.is_set() else b'{"status":"not ready"}')
            elif self.path == "/status":
                payload = replay_controller.snapshot() if replay_controller else {"running": False, "available_clips": available_clips()}
                self._send(200, json.dumps(payload).encode("utf-8"))
            elif self.path == "/metrics":
                self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            else:
                self._send(404, b'{"error":"not found"}')

        def do_POST(self):
            if self.path != "/replay":
                self._send(404, b'{"detail":"not found"}')
                return
            if replay_controller is None or not ready_event.is_set():
                self._send(503, b'{"detail":"ingestor is not ready"}')
                return
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            try:
                body = json.loads(raw) if raw.strip() else {}
            except ValueError:
                self._send(400, b'{"detail":"invalid JSON body"}')
                return
            code, payload = replay_controller.trigger(body.get("clip"))
            self._send(code, json.dumps(payload).encode("utf-8"))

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
        "message.timeout.ms": 60000,  # A busy laptop can stall Kafka for a while.
    })
    if "waveforms" not in producer.list_topics(timeout=10).topics:
        raise RuntimeError("The Kafka topic 'waveforms' is missing. Run the topic setup first.")
    return producer


def send_replay(clip, bootstrap, *, producer=None, stop_event=None, on_window=None):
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
        if on_window is not None:
            on_window(count)

    pending = producer.flush(60)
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

    replay_ctrl = ReplayController(bootstrap, args.clip, stop_event=stop_event)
    server = start_probe_server(int(os.environ.get("METRICS_PORT", "9100")), ready_event, replay_controller=replay_ctrl)
    try:
        producer = _make_producer(bootstrap)
        replay_ctrl.producer = producer
        ready_event.set()
        log_json(event="ready", clip=args.clip, kafka=bootstrap, loop=args.loop)
        while not stop_event.is_set():
            replay_ctrl.run_sync(args.clip)
            if not args.loop or stop_event.wait(10):
                break
        stop_event.wait()
    finally:
        ready_event.clear()
        server.shutdown()


if __name__ == "__main__":
    main()
