"""Check Umbertide and picker recovery on a fresh kind deployment."""

import argparse
import csv
import json
import subprocess
import time
from datetime import datetime
from pathlib import Path

WINDOW_COUNT = 78


def wait_for(description, check, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(3)
    raise RuntimeError(f"Timed out waiting for {description}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="kind-quakeshift-ci")
    parser.add_argument("--namespace", default="quakeshift")
    args = parser.parse_args()

    def kubectl(*command):
        return subprocess.check_output(
            ["kubectl", "--context", args.context, "-n", args.namespace, *command],
            encoding="utf-8", timeout=120,
        )

    def ingestor_logs():
        return [
            json.loads(line) for line in kubectl("logs", "deployment/ingestor").splitlines()
            if line.startswith("{")
        ]

    api_pod = kubectl("get", "pods", "-l", "app=results-api", "-o", "jsonpath={.items[0].metadata.name}")
    events_path = f"/api/v1/namespaces/{args.namespace}/pods/{api_pod}:8000/proxy/events"
    if json.loads(kubectl("get", "--raw", events_path)):
        raise RuntimeError("The smoke test needs an empty results database.")

    wait_for("the first waveform windows", lambda: any("window_id" in row for row in ingestor_logs()), 120)
    if any(row.get("event") == "replay_complete" for row in ingestor_logs()):
        raise RuntimeError("The replay finished before the picker could be interrupted.")
    picker = kubectl("get", "pods", "-l", "app=picker-balanced", "-o", "jsonpath={.items[0].metadata.name}")
    print(f"Stopping {picker} during replay.", flush=True)
    kubectl("delete", "pod", picker, "--grace-period=0", "--force", "--wait=false")
    kubectl("rollout", "status", "deployment/picker-balanced", "--timeout=90s")

    complete = wait_for(
        "the replay to finish",
        lambda: next((row for row in ingestor_logs() if row.get("event") == "replay_complete"), None),
        180,
    )
    if complete["windows"] != WINDOW_COUNT:
        raise RuntimeError(f"Expected {WINDOW_COUNT} waveform windows, got {complete['windows']}.")

    def picker_caught_up():
        output = kubectl(
            "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", "kafka:9092", "--describe", "--group", "live-pickers",
        )
        rows = [line.split()[2:5] for line in output.splitlines() if line.split()[:2] == ["live-pickers", "waveforms"]]
        ends = [int(end) for _, _, end in rows if end.isdigit()]
        return len(ends) == 6 and sum(ends) == WINDOW_COUNT and all(
            int(offset if offset != "-" else "0") == int(end) for _, offset, end in rows
        )

    wait_for("the replacement picker to commit all windows", picker_caught_up, 90)
    ready_pods = kubectl("get", "pods", "-l", "app=picker-balanced", "-o", "name").splitlines()
    if len(ready_pods) != 1 or ready_pods[0] == f"pod/{picker}":
        raise RuntimeError(f"Expected a replacement for {picker}, got {ready_pods}.")
    reference = Path(__file__).resolve().parents[1] / "data/replay/emsc_reference.csv"
    with reference.open(encoding="utf-8", newline="") as file:
        umbertide = next(row for row in csv.DictReader(file) if row["event_id"] == "20230309_0000266")
    origin = datetime.fromisoformat(umbertide["origin_time_utc"])

    def matching_events():
        return [
            event for event in json.loads(kubectl("get", "--raw", events_path))
            if abs((datetime.fromisoformat(event["first_pick_time"]) - origin).total_seconds()) <= 10
        ]

    events = wait_for("the Umbertide earthquake in /events", matching_events, 30)
    if len(events) != 1:
        raise RuntimeError(f"Expected one matching event, got {events}.")
    event = events[0]
    if (event["station_count"], event["detected_by_profile"], event["source"]) != (6, "balanced", "live"):
        raise RuntimeError(f"Expected a live balanced detection from six stations, got {event}.")
    latency = event["pipeline_latency_s"]
    if latency is None:
        raise RuntimeError("The event is missing its replay latency.")
    print(f"Passed: {WINDOW_COUNT} windows after picker restart, one matching event, latency {latency} s.")


if __name__ == "__main__":
    main()
