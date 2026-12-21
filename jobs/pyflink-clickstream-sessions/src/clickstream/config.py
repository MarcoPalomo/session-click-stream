"""Parsing of the replay-related settings (pure, no PyFlink import).

STARTING_OFFSETS  where the source starts when the job has NO state to restore
                  (on restore, offsets always come from the checkpoint/savepoint):
                    committed (default) | earliest | latest | timestamp:<epoch_ms>
STOP_AT           makes the source bounded (replay of a range, then the job finishes):
                    none (default) | latest | timestamp:<epoch_ms>

Note: Kafka timestamps are the records' *produce* (or log-append) time, not the
event time carried in the payload.
"""

from __future__ import annotations

from typing import NamedTuple, Optional


class OffsetSpec(NamedTuple):
    kind: str
    timestamp_ms: Optional[int] = None


_START_KINDS = {"committed", "earliest", "latest"}
_STOP_KINDS = {"none", "latest"}


def _parse(raw: str, simple_kinds: set, name: str) -> OffsetSpec:
    value = (raw or "").strip().lower()
    if value in simple_kinds:
        return OffsetSpec(value)
    if value.startswith("timestamp:"):
        ts = value.split(":", 1)[1]
        if ts.isdigit() and int(ts) > 0:
            return OffsetSpec("timestamp", int(ts))
    allowed = " | ".join(sorted(simple_kinds) + ["timestamp:<epoch_ms>"])
    raise ValueError(f"invalid {name}={raw!r}, expected {allowed}")


def parse_starting_offsets(raw: str) -> OffsetSpec:
    return _parse(raw, _START_KINDS, "STARTING_OFFSETS")


def parse_stop_at(raw: str) -> OffsetSpec:
    return _parse(raw, _STOP_KINDS, "STOP_AT")
