import json

import pytest

from clickstream.events import ClickEvent
from clickstream.sessionize import parse_event, split_sessions, summarize, to_json

MIN = 60_000
GAP = 30 * MIN


def ev(ts_ms, page="/home", event_type="page_view", user="u1", eid=None):
    return ClickEvent(eid or f"e{ts_ms}", user, ts_ms, page, event_type)


def test_parse_valid_event_keeps_traceparent():
    raw = json.dumps(
        {
            "event_id": "e1",
            "user_id": "u1",
            "ts_ms": 1_700_000_000_000,
            "page": "/p/42",
            "event_type": "click",
            "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        }
    )
    e = parse_event(raw)
    assert e is not None
    assert e.user_id == "u1" and e.ts_ms == 1_700_000_000_000
    assert e.traceparent.startswith("00-4bf92f35")


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        b"\xff\xfe",
        "[]",
        json.dumps({"event_id": "e1", "user_id": "u1", "page": "/"}),  # missing fields
        json.dumps({"event_id": "e", "user_id": "u", "ts_ms": 1, "page": "/", "event_type": "hack"}),
        json.dumps({"event_id": "e", "user_id": "u", "ts_ms": "abc", "page": "/", "event_type": "click"}),
        json.dumps({"event_id": "e", "user_id": "u", "ts_ms": -5, "page": "/", "event_type": "click"}),
    ],
)
def test_parse_rejects_poison_pills(raw):
    assert parse_event(raw) is None


def test_split_sessions_on_inactivity_gap():
    events = [ev(0), ev(10 * MIN), ev(10 * MIN + GAP), ev(10 * MIN + GAP + 1)]
    sessions = split_sessions(events, GAP)
    assert [len(s) for s in sessions] == [2, 2]


def test_split_sessions_handles_out_of_order_input():
    events = [ev(20 * MIN), ev(0), ev(100 * MIN), ev(5 * MIN)]
    sessions = split_sessions(events, GAP)
    assert [[e.ts_ms for e in s] for s in sessions] == [[0, 5 * MIN, 20 * MIN], [100 * MIN]]


def test_summarize_detects_conversion_and_landing_exit_pages():
    events = [
        ev(5 * MIN, "/cart", "add_to_cart"),
        ev(0, "/home"),
        ev(9 * MIN, "/checkout", "purchase"),
        ev(2 * MIN, "/p/1", "click"),
        ev(3 * MIN, "/p/1"),
    ]
    s = summarize("u1", events)
    assert s.landing_page == "/home" and s.exit_page == "/checkout"
    assert s.converted is True
    assert s.event_count == 5 and s.distinct_pages == 4
    assert s.duration_s == 540.0


def test_summarize_rejects_empty_and_serializes_stably():
    with pytest.raises(ValueError):
        summarize("u1", [])
    out = json.loads(to_json(summarize("u1", [ev(1000)])))
    assert out["converted"] is False and out["duration_s"] == 0.0
    assert list(out) == sorted(out)  # stable key order for downstream diffing
