"""Check a reviewed edge event or a live mode switch on the experiment cluster."""

import argparse
import json
import time
from datetime import datetime, timezone

from evaluator.__main__ import clip_bounds
from scripts import compare_replays as replay
from scripts.check_replay import wait_for
from scripts.download_replay import EDGE_REPLAY

VISSO_P = {
    "IV.MURB": "09.51", "IV.ATFO": "10.08", "IV.ATVO": "11.73",
    "IV.ATPC": "12.59", "IV.ATMI": "13.09", "IV.APEC": "14.20",
}
TYROL_ORIGIN = datetime.fromisoformat("2024-10-31T19:19:42.51Z").timestamp()
POST_OVERRIDE = """
import sys
from urllib.request import Request, urlopen

request = Request("http://carbon-controller:8002/override", data=sys.stdin.buffer.read(),
                  headers={"Content-Type": "application/json"})
with urlopen(request, timeout=10) as response:
    print(response.read().decode())
"""


def utc(timestamp):
    return datetime.fromtimestamp(timestamp, timezone.utc).isoformat()


def epoch(value):
    return datetime.fromisoformat(value).timestamp()


def replay_offset(pod):
    return wait_for("replay start", lambda: next(
        (row["replay_offset_s"] for row in replay.logs(pod) if row.get("event") == "replay_started"), None,
    ), 40)


def finish(pod, windows):
    replay.kubectl("wait", f"pod/{pod}", "--for=jsonpath={.status.phase}=Succeeded", "--timeout=220s", timeout=235)
    published = next(row["windows"] for row in replay.logs(pod) if row.get("event") == "done")
    if published != windows:
        raise RuntimeError(f"Expected {windows} windows, got {published}")
    wait_for("live picker offsets", lambda: replay.caught_up("live-pickers", "waveforms"), 45)
    wait_for("associator offsets", lambda: replay.caught_up("associator", "picks"), 45)


def events():
    return json.loads(replay.sql("SELECT COALESCE(json_agg(events ORDER BY id), '[]') FROM events"))


def live_commit(event, offset, clip_start):
    return next(
        epoch(row["timestamp"]) for row in replay.logs("deployment/associator")
        if row.get("action") == "inserted" and row.get("source") == "live" and row.get("event_id") == event["id"]
        and epoch(row["timestamp"]) >= clip_start + offset
    )


def check_visso(profile):
    replay.prepare_replay(EDGE_REPLAY, profile)
    pod = replay.start_replay(EDGE_REPLAY, profile, "edge")
    finish(pod, replay.WINDOWS["IV"])
    offset = replay_offset(pod)
    start, _ = clip_bounds(EDGE_REPLAY)
    reviewed = {station: epoch(f"2023-05-11T23:42:{seconds}Z") for station, seconds in VISSO_P.items()}
    rows = []
    for event in events():
        if event["source"] != "live" or event["detected_by_profile"] != profile:
            raise RuntimeError(f"Unexpected event source or profile during the {profile} replay")
        stations = sorted({
            pick["station"] for pick in event["picks"]
            if pick["phase"] == "P" and pick["station"] in reviewed
            and abs(epoch(pick["pick_time"]) - reviewed[pick["station"]]) <= 0.5
        })
        commit = live_commit(event, offset, start.timestamp())
        rows.append({
            "reviewed_stations": stations,
            "first_pick_utc": event["first_pick_time"],
            "reviewed_arrival_to_commit_s": round(commit - offset - min(reviewed.values()), 3),
        })
    return {"profile": profile, "events": rows}


def check_handoff():
    replay.prepare_replay("tyrol", "eco")
    replay.configure_signal(360)
    previous_interval = replay.kubectl(
        "get", "deployment/carbon-controller",
        "-o", "jsonpath={.spec.template.spec.containers[0].env[?(@.name=='RECONCILE_INTERVAL_SECONDS')].value}",
    ).strip()
    replay.kubectl("set", "env", "deployment/carbon-controller", "RECONCILE_INTERVAL_SECONDS=2")
    try:
        replay.start_signal()
        replay.scale("carbon-controller", 1)
        pod = replay.start_replay("tyrol", "handoff", "local")
        replay.kubectl("wait", f"pod/{pod}", "--for=condition=Ready", "--timeout=40s")
        offset = replay_offset(pod)
        start, end = (bound.timestamp() for bound in clip_bounds("tyrol"))
        first_arrival = TYROL_ORIGIN + 1.5
        time.sleep(max(0, first_arrival + offset - time.time()))
        requested = time.time()
        replay.kubectl("exec", "-i", "deployment/results-api", "--", "python", "-c", POST_OVERRIDE, data=json.dumps({
            "profile": "balanced", "duration_minutes": 5, "reason": "replay-handoff-check",
        }))
        finish(pod, replay.WINDOWS["OE"])
        changes = json.loads(replay.sql(
            "SELECT COALESCE(json_agg(profile_changes ORDER BY id), '[]') FROM profile_changes"
        ))
        handoff = next(change for change in changes if change["from_profile"] == "eco"
                       and change["to_profile"] == "balanced" and change["reason"] == "override:replay-handoff-check")
        before, = events()
        commit = live_commit(before, offset, start)
    finally:
        reset_env = (
            f"RECONCILE_INTERVAL_SECONDS={previous_interval}" if previous_interval else "RECONCILE_INTERVAL_SECONDS-"
        )
        replay.kubectl("set", "env", "deployment/carbon-controller", reset_env)
        replay.scale("carbon-controller", 0)

    backfill = "backfill-handoff-check"
    image = replay.kubectl("get", "deployment/picker-performance", "-o", "jsonpath={.spec.template.spec.containers[0].image}")
    replay.kubectl("delete", "pod", backfill, "--ignore-not-found")
    replay.kubectl("run", backfill, f"--image={image}", "--image-pull-policy=Never", "--restart=Never",
                   "--env=KAFKA_BOOTSTRAP=kafka.quakeshift.svc:9092", "--env=PICKER_MODE=backfill",
                   "--env=BACKFILL_PERIOD_ID=0", f"--env=BACKFILL_START={utc(start + offset)}",
                   f"--env=BACKFILL_END={utc(end + offset)}", "--env=OMP_NUM_THREADS=2")
    replay.kubectl("wait", f"pod/{backfill}", "--for=jsonpath={.status.phase}=Succeeded", "--timeout=150s")
    wait_for("backfill picks reaching the associator", lambda: replay.caught_up("associator", "picks"), 45)
    after, = events()
    backfill_stations = int(replay.sql(
        "SELECT count(DISTINCT payload->>'station') FROM association_picks "
        f"WHERE source='backfill' AND payload->>'phase'='P' AND pick_time BETWEEN '{utc(TYROL_ORIGIN)}' "
        f"AND '{utc(TYROL_ORIGIN + 10)}'"
    ))
    fields = ("id", "source", "created_at", "detected_by_profile", "pipeline_latency_s")
    if (before["source"] != "live" or abs(epoch(before["first_pick_time"]) - TYROL_ORIGIN) > 10
            or abs(requested - offset - first_arrival) > 2
            or not requested <= commit <= first_arrival + offset + 60 or backfill_stations < 3
            or any(before[field] != after[field] for field in fields)):
        raise RuntimeError("Handoff or backfill failed the live and single-event checks")
    return {
        "request_after_first_arrival_s": round(requested - offset - first_arrival, 3),
        "balanced_ready_after_first_arrival_s": round(epoch(handoff["changed_at"]) - offset - first_arrival, 3),
        "live_commit_after_first_arrival_s": round(commit - offset - first_arrival, 3),
        "saved_by": before["detected_by_profile"],
        "backfill_stations": backfill_stations,
        "events_after_backfill": 1,
        "original_live_metadata_preserved": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=("edge", "handoff"))
    args = parser.parse_args()
    if args.case == "handoff":
        print(json.dumps(check_handoff()), flush=True)
    else:
        for profile in replay.PROFILES:
            print(f"Replaying Visso in {profile}", flush=True)
            print(json.dumps(check_visso(profile)), flush=True)


if __name__ == "__main__":
    main()
