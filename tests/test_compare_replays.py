import pytest

from scripts import compare_replays as replay
from scripts import verify_replays as verify


def test_prepare_replay_starts_only_the_requested_picker(monkeypatch):
    scales = []
    monkeypatch.setattr(replay, "scale", lambda name, count: scales.append((name, count)))
    monkeypatch.setattr(replay, "kubectl", lambda *args, **kwargs: None)
    monkeypatch.setattr(replay, "sql", lambda statement: None)

    replay.prepare_replay("tyrol", "eco")

    assert scales == [
        ("carbon-controller", 0),
        ("picker-eco", 0),
        ("picker-balanced", 0),
        ("picker-performance", 0),
        ("picker-eco", 1),
    ]


def test_check_handoff_uses_local_image_and_restores_reconcile_interval(monkeypatch):
    kubectl_calls = []
    started = []
    scales = []

    def fake_kubectl(*args, **kwargs):
        kubectl_calls.append(args)
        if args[:2] == ("get", "deployment/carbon-controller"):
            return ""
        if args[:2] == ("wait", "pod/replay-tyrol-handoff"):
            raise RuntimeError("boom")
        return ""

    monkeypatch.setattr(replay, "prepare_replay", lambda clip, profile: None)
    monkeypatch.setattr(replay, "configure_signal", lambda dirty: None)
    monkeypatch.setattr(replay, "start_signal", lambda: None)
    monkeypatch.setattr(replay, "scale", lambda name, count: scales.append((name, count)))
    monkeypatch.setattr(replay, "kubectl", fake_kubectl)
    monkeypatch.setattr(
        replay, "start_replay",
        lambda clip, label, tag: started.append((clip, label, tag)) or "replay-tyrol-handoff",
    )

    with pytest.raises(RuntimeError, match="boom"):
        verify.check_handoff()

    assert started == [("tyrol", "handoff", "local")]
    assert ("set", "env", "deployment/carbon-controller", "RECONCILE_INTERVAL_SECONDS=2") in kubectl_calls
    assert ("set", "env", "deployment/carbon-controller", "RECONCILE_INTERVAL_SECONDS-") in kubectl_calls
    assert scales[-1] == ("carbon-controller", 0)
