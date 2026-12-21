#!/usr/bin/env python3
"""Compare two dumps of session summaries (JSON lines), e.g. live vs replay.

  compare_sessions.py live.jsonl                 # stats + duplicate check
  compare_sessions.py live.jsonl replay.jsonl    # stats side by side + diff
  compare_sessions.py live.jsonl replay.jsonl --until-ms 1766300000000

A session is identified by (user_id, session_start_ms). With identical
parameters, a replay must reproduce the live sessions; with another session gap
the keys differ and the aggregates tell the story.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter


def load(path: str, since_ms: int | None, until_ms: int | None) -> list[dict]:
    rows = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line.startswith("{"):
                continue  # console-consumer noise
            row = json.loads(line)
            if since_ms is not None and row["session_start_ms"] < since_ms:
                continue
            if until_ms is not None and row["session_end_ms"] > until_ms:
                continue
            rows.append(row)
    return rows


def key(row: dict) -> tuple:
    return row["user_id"], row["session_start_ms"]


def stats(rows: list[dict]) -> dict:
    n = len(rows) or 1
    return {
        "sessions": len(rows),
        "users": len({r["user_id"] for r in rows}),
        "duplicates": sum(c - 1 for c in Counter(map(key, rows)).values() if c > 1),
        "conversion_rate_%": round(100 * sum(r["converted"] for r in rows) / n, 2),
        "avg_duration_s": round(sum(r["duration_s"] for r in rows) / n, 1),
        "avg_events": round(sum(r["event_count"] for r in rows) / n, 2),
    }


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("files", nargs="+", metavar="FILE")
    p.add_argument("--since-ms", type=int, help="ignore sessions starting before")
    p.add_argument("--until-ms", type=int, help="ignore sessions ending after (still open elsewhere)")
    p.add_argument("--show", type=int, default=5, help="examples of differences to print")
    args = p.parse_args()
    if len(args.files) > 2:
        p.error("at most two files")

    datasets = [load(f, args.since_ms, args.until_ms) for f in args.files]
    all_stats = [stats(d) for d in datasets]
    width = max(len(f) for f in args.files) + 2
    print(f"{'':22}" + "".join(f"{f:>{width}}" for f in args.files))
    for metric in all_stats[0]:
        print(f"{metric:22}" + "".join(f"{s[metric]:>{width}}" for s in all_stats))

    if any(s["duplicates"] for s in all_stats):
        print("\n!! duplicates found: same (user_id, session_start_ms) emitted twice")

    if len(datasets) == 2:
        a = {key(r): r for r in datasets[0]}
        b = {key(r): r for r in datasets[1]}
        common = a.keys() & b.keys()
        different = [k for k in common if a[k] != b[k]]
        only_a, only_b = a.keys() - b.keys(), b.keys() - a.keys()
        print(f"\nidentical: {len(common) - len(different)}  different: {len(different)}  "
              f"only in {args.files[0]}: {len(only_a)}  only in {args.files[1]}: {len(only_b)}")
        for k in different[: args.show]:
            print(f"  ≠ {k}\n    {a[k]}\n    {b[k]}")
        for label, keys in ((args.files[0], only_a), (args.files[1], only_b)):
            for k in sorted(keys)[: args.show]:
                print(f"  only in {label}: {k}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
