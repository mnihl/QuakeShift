from datetime import datetime
from unittest.mock import Mock

import pytest
from fastapi import HTTPException

from results_api import __main__ as api


def test_event_filters_use_arrival_time_and_original_detection(monkeypatch):
    since = datetime.fromisoformat("2023-03-09T19:08:00Z")
    until = datetime.fromisoformat("2023-03-09T19:09:00Z")
    fetch = Mock(return_value=[{"id": 1}])
    monkeypatch.setattr(api, "fetch_rows", fetch)

    assert api.list_events(since, until, "balanced", "live") == [{"id": 1}]
    query, parameters = fetch.call_args.args
    assert "WHERE first_pick_time >= %s AND first_pick_time < %s" in query
    assert "AND detected_by_profile = %s AND source = %s" in query
    assert parameters == [since, until, "balanced", "live"]


def test_inverted_time_range_is_rejected():
    since = datetime.fromisoformat("2023-03-09T19:09:00Z")
    until = datetime.fromisoformat("2023-03-09T19:08:00Z")
    with pytest.raises(HTTPException) as error:
        api.list_events(since=since, until=until)
    assert error.value.status_code == 422


def test_event_details_include_picks_and_missing_event_returns_404(monkeypatch):
    event = {"id": 1, "picks": [{"station": "IV.ATVO", "phase": "P"}]}
    fetch = Mock(side_effect=[[event], []])
    monkeypatch.setattr(api, "fetch_rows", fetch)

    assert api.get_event(1) == event
    with pytest.raises(HTTPException) as error:
        api.get_event(2)
    assert error.value.status_code == 404


def test_readiness_returns_503_when_postgres_is_unreachable(monkeypatch):
    connect = Mock(side_effect=api.psycopg.OperationalError("unreachable"))
    monkeypatch.setattr(api.psycopg, "connect", connect)

    assert api.health() == {"status": "ok"}
    with pytest.raises(HTTPException) as error:
        api.ready()
    assert error.value.status_code == 503
