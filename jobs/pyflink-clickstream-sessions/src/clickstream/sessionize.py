"""Pure sessionization logic (no PyFlink dependency).

In production, session boundaries are computed by Flink's
EventTimeSessionWindows; `split_sessions` reproduces the same semantics so the
behaviour can be tested and reasoned about offline. `summarize` is called as-is
from the Flink ProcessWindowFunction.
"""

from __future__ import annotations

import json
from typing import Iterable, List, Optional

from .events import CONVERSION_EVENT, EVENT_TYPES, ClickEvent, SessionSummary

_REQUIRED = ("event_id", "user_id", "ts_ms", "page", "event_type")


def parse_event(raw: str | bytes) -> Optional[ClickEvent]:
    """Parse a JSON record into a ClickEvent; return None if it is malformed.

    Malformed records must never crash the job (poison-pill protection): the
    caller counts them in a metric and drops them.
    """
    try:
        data = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict) or any(k not in data for k in _REQUIRED):
        return None
    if data["event_type"] not in EVENT_TYPES:
        return None
    try:
        ts_ms = int(data["ts_ms"])
    except (ValueError, TypeError):
        return None
    if ts_ms <= 0:
        return None
    return ClickEvent(
        event_id=str(data["event_id"]),
        user_id=str(data["user_id"]),
        ts_ms=ts_ms,
        page=str(data["page"]),
        event_type=data["event_type"],
        traceparent=data.get("traceparent"),
    )


def split_sessions(events: Iterable[ClickEvent], gap_ms: int) -> List[List[ClickEvent]]:
    """Group one user's events into sessions separated by inactivity > gap_ms.

    Input order does not matter (events arrive out of order in Kafka).
    Matches Flink session-window semantics: two events belong to the same
    session iff the distance between them is strictly less than the gap.
    """
    if gap_ms <= 0:
        raise ValueError("gap_ms must be > 0")
    ordered = sorted(events, key=lambda e: e.ts_ms)
    sessions: List[List[ClickEvent]] = []
    for event in ordered:
        if sessions and event.ts_ms - sessions[-1][-1].ts_ms < gap_ms:
            sessions[-1].append(event)
        else:
            sessions.append([event])
    return sessions


def summarize(user_id: str, events: Iterable[ClickEvent]) -> SessionSummary:
    ordered = sorted(events, key=lambda e: e.ts_ms)
    if not ordered:
        raise ValueError("cannot summarize an empty session")
    start, end = ordered[0].ts_ms, ordered[-1].ts_ms
    return SessionSummary(
        user_id=user_id,
        session_start_ms=start,
        session_end_ms=end,
        duration_s=(end - start) / 1000.0,
        event_count=len(ordered),
        distinct_pages=len({e.page for e in ordered}),
        landing_page=ordered[0].page,
        exit_page=ordered[-1].page,
        converted=any(e.event_type == CONVERSION_EVENT for e in ordered),
    )


def to_json(summary: SessionSummary) -> str:
    return json.dumps(summary.to_dict(), separators=(",", ":"), sort_keys=True)
