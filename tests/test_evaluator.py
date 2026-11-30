from evaluator.__main__ import evaluate


def event(event_id, timestamp, source="live", latency=7.41):
    return {
        "id": event_id, "first_pick_time": timestamp, "source": source,
        "pipeline_latency_s": latency, "detected_by_profile": "eco",
    }


def test_matches_once_and_keeps_extra_detection():
    score = evaluate("umbertide", [
        event(1, "2023-03-09T19:07:38.040Z"),
        event(2, "2023-03-09T19:08:08.710Z"),
        event(3, "2023-03-09T19:08:14.000Z"),
        event(4, "2024-10-31T19:19:43.000Z"),
    ])
    assert score["matches"] == {"20230309_0000266": 2}
    assert score["unmatched"] == [1, 3]
    assert score["recall"] == 1
    assert score["precision"] == 1 / 3
    assert score["live_timings"][0]["origin_to_commit_s"] == 9.72
    assert score["pipeline_latency_s"]["p95"] == 7.41


def test_distinguishes_missed_from_recovered():
    missed = evaluate("tyrol", [])
    assert missed["missed"] == ["20241031_0000218"]
    assert missed["recall"] == 0
    assert missed["precision"] is None
    recovered = evaluate("tyrol", [event(1, "2024-10-31T19:19:44Z", "backfill", None)])
    assert recovered["recall"] == 1
    assert recovered["live_recall"] == 0
    assert recovered["recovered"] == ["20241031_0000218"]
    assert recovered["pipeline_latency_s"]["samples"] == 0


def test_quiet_replay_has_no_catalogue_score():
    score = evaluate("tyrol_quiet", [event(1, "2024-10-30T02:21:00Z")])
    assert score["reference_count"] == 0
    assert score["recall"] is None
    assert score["precision"] is None
    assert score["unmatched"] == [1]


def test_backfill_delay_uses_replay_time_and_leaves_live_target_unmet():
    recovered = event(1, "2024-10-16T01:15:46Z", "backfill", None)
    recovered["created_at"] = "2024-10-16T02:18:16Z"
    score = evaluate("tyrol_small", [recovered], replay_offset_s=3600)
    assert score["live_recall"] == 0
    assert score["recall"] == 1
    assert score["backfill_timings"] == [{"reference_id": "20241016_0000007", "first_pick_to_save_s": 150}]
    assert score["pipeline_latency_s"]["samples"] == 0
