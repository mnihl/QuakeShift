"""Score a replay against the EMSC reference catalogue."""

import argparse
import csv
import json
import os
from datetime import datetime
from pathlib import Path
from statistics import median, quantiles
from urllib.parse import urlencode
from urllib.request import urlopen

from scripts.download_replay import CLIPS, QUIET_REPLAY

REFERENCE = Path(__file__).resolve().parents[1] / "data/replay/emsc_reference.csv"
MATCH_SECONDS = 10


def clip_bounds(clip):
    return tuple(datetime.fromisoformat(CLIPS[clip][key] + "+00:00") for key in ("start_time", "end_time"))


def match_events(reference, events):
    candidates = []
    for known in reference:
        origin = datetime.fromisoformat(known["origin_time_utc"])
        for event in events:
            offset = (datetime.fromisoformat(event["first_pick_time"]) - origin).total_seconds()
            if abs(offset) <= MATCH_SECONDS:
                candidates.append((abs(offset), known["event_id"], event["id"], offset, event))

    matches, used = {}, set()
    for _, reference_id, event_id, offset, event in sorted(candidates, key=lambda pair: pair[:3]):
        if reference_id not in matches and event_id not in used:
            matches[reference_id] = (event, offset)
            used.add(event_id)
    return matches, used


def evaluate(clip, events, *, replay_offset_s=None):
    start, end = clip_bounds(clip)
    with REFERENCE.open(encoding="utf-8", newline="") as file:
        reference = [
            row for row in csv.DictReader(file)
            if start <= datetime.fromisoformat(row["origin_time_utc"]) < end
        ]
    if not reference and clip != QUIET_REPLAY:
        raise ValueError(f"No reference earthquakes for {clip}")
    events = [event for event in events if start <= datetime.fromisoformat(event["first_pick_time"]) < end]
    live, _ = match_events(reference, [event for event in events if event["source"] == "live"])
    matches, used = match_events(reference, events)
    timings = []
    for reference_id, (event, offset) in live.items():
        latency = event["pipeline_latency_s"]
        if latency is not None:
            timings.append({
                "reference_id": reference_id,
                "profile": event["detected_by_profile"],
                "pipeline_latency_s": latency,
                "origin_to_commit_s": round(latency + offset, 3),
            })
    values = [timing["pipeline_latency_s"] for timing in timings]
    recovered = sorted(matches.keys() - live.keys())
    backfill_timings = []
    if replay_offset_s is not None:
        for reference_id in recovered:
            event, _ = matches[reference_id]
            if event["source"] != "backfill":
                continue
            first_pick = datetime.fromisoformat(event["first_pick_time"]).timestamp() + replay_offset_s
            saved = datetime.fromisoformat(event["created_at"]).timestamp()
            backfill_timings.append({"reference_id": reference_id, "first_pick_to_save_s": round(saved - first_pick, 3)})
    return {
        "clip": clip,
        "reference_count": len(reference),
        "matches": {reference_id: event["id"] for reference_id, (event, _) in matches.items()},
        "missed": [row["event_id"] for row in reference if row["event_id"] not in matches],
        "unmatched": [event["id"] for event in events if event["id"] not in used],
        "recall": len(matches) / len(reference) if reference else None,
        "precision": len(matches) / len(events) if reference and events else None,
        "live_recall": len(live) / len(reference) if reference else None,
        "recovered": recovered,
        "backfill_timings": backfill_timings,
        "live_timings": timings,
        "pipeline_latency_s": {
            "samples": len(values),
            "median": median(values) if values else None,
            "p95": quantiles(values, n=100, method="inclusive")[94] if len(values) > 1 else next(iter(values), None),
            "max": max(values, default=None),
        },
    }


def read_events(clip, results_url):
    start, end = clip_bounds(clip)
    query = urlencode({"since": start.isoformat(), "until": end.isoformat()})
    with urlopen(f"{results_url.rstrip('/')}/events?{query}", timeout=10) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("clip", choices=CLIPS)
    parser.add_argument("--results-url", default=os.environ.get("RESULTS_URL", "http://localhost:8000"))
    args = parser.parse_args()
    print(json.dumps(evaluate(args.clip, read_events(args.clip, args.results_url)), indent=2))


if __name__ == "__main__":
    main()
