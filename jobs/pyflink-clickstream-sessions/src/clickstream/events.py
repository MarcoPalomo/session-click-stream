"""Domain model for the clickstream sessionization job.

Deliberately free of any PyFlink import so that the business logic can be
unit-tested with plain pytest, without a JVM.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Optional

EVENT_TYPES = frozenset({"page_view", "click", "add_to_cart", "purchase"})
CONVERSION_EVENT = "purchase"


@dataclass(frozen=True)
class ClickEvent:
    event_id: str
    user_id: str
    ts_ms: int  # event time, epoch milliseconds
    page: str
    event_type: str
    # W3C trace context propagated in the payload (PyFlink's value-only Kafka
    # deserializer does not expose record headers). Unused until the OTel
    # tracing phase — see docs/roadmap.md.
    traceparent: Optional[str] = None


@dataclass(frozen=True)
class SessionSummary:
    user_id: str
    session_start_ms: int
    session_end_ms: int
    duration_s: float
    event_count: int
    distinct_pages: int
    landing_page: str
    exit_page: str
    converted: bool

    def to_dict(self) -> dict:
        return asdict(self)
