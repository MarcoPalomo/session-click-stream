#!/usr/bin/env python3
"""Synthetic clickstream generator.

Simulates users browsing in bursts separated by idle gaps, with a configurable
share of out-of-order and malformed records (to exercise watermarks and the
poison-pill path of the job).

  # print to stdout
  ./gen_clickstream.py --dry-run --users 5 --rate 20 --duration 10
  # produce to Kafka (pip install confluent-kafka)
  kubectl -n kafka port-forward svc/clickstream-kafka-bootstrap 9092
  ./gen_clickstream.py --bootstrap localhost:9092 --rate 200
  # pipe into kafka-console-producer (no Python Kafka client needed), with
  # 2 h of simulated history produced instantly before going live
  ./gen_clickstream.py --dry-run --print-key --backfill 7200 | kubectl -n kafka exec -i \
      clickstream-dual-role-0 -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
      --topic clickstream.events --property parse.key=true --property key.separator=$'\t'
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
import uuid

PAGES = ["/home", "/search", "/p/1", "/p/2", "/p/3", "/p/42", "/cart", "/checkout"]
FLOW = {  # crude funnel: next event type given current page
    "/cart": ["add_to_cart", "page_view", "click"],
    "/checkout": ["purchase", "page_view"],
}


def traceparent() -> str:
    """Random W3C traceparent — placeholder until the OTel SDK phase."""
    return f"00-{os.urandom(16).hex()}-{os.urandom(8).hex()}-01"


def make_event(user: str, now_ms: int, rng: random.Random, args) -> str:
    if rng.random() < args.malformed_rate:
        return rng.choice(['{"broken":', "not-json", '{"user_id":"x"}'])
    page = rng.choice(PAGES)
    ts = now_ms
    if rng.random() < args.late_rate:  # out-of-order, within ~2x the watermark bound
        ts -= rng.randint(1_000, 20_000)
    event = {
        "event_id": str(uuid.uuid4()),
        "user_id": user,
        "ts_ms": ts,
        "page": page,
        "event_type": rng.choice(FLOW.get(page, ["page_view", "click"])),
    }
    if args.with_traceparent:
        event["traceparent"] = traceparent()
    return json.dumps(event, separators=(",", ":"))


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="clickstream.events")
    p.add_argument("--users", type=int, default=100)
    p.add_argument("--rate", type=float, default=50.0, help="events per second")
    p.add_argument("--duration", type=float, default=0, help="seconds, 0 = forever")
    p.add_argument("--idle-prob", type=float, default=0.02, help="chance a user goes idle after an event")
    p.add_argument("--idle-min", type=float, default=60, help="min idle seconds")
    p.add_argument("--idle-max", type=float, default=45 * 60, help="max idle seconds (> session gap => new session)")
    p.add_argument("--backfill", type=float, default=0,
                   help="first emit N seconds of simulated history (event time in the past) as fast as possible")
    p.add_argument("--late-rate", type=float, default=0.05)
    p.add_argument("--malformed-rate", type=float, default=0.001)
    p.add_argument("--with-traceparent", action="store_true")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--dry-run", action="store_true", help="print to stdout instead of Kafka")
    p.add_argument("--print-key", action="store_true", help="with --dry-run: print '<user_id>\\t<json>'")
    args = p.parse_args()

    rng = random.Random(args.seed)
    users = [f"user-{i:05d}" for i in range(args.users)]
    idle_until: dict[str, float] = {}

    producer = None
    if not args.dry_run:
        try:
            from confluent_kafka import Producer
        except ImportError:
            print("confluent-kafka missing: pip install confluent-kafka (or use --dry-run)", file=sys.stderr)
            return 1
        producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20, "enable.idempotence": True})

    start, sent = time.time(), 0
    # Simulated clock for the backfill phase: event time advances by 1/rate per
    # event without sleeping, until it catches up with the wall clock.
    sim_now = start - args.backfill if args.backfill > 0 else None
    try:
        while not args.duration or time.time() - start < args.duration:
            if sim_now is not None and sim_now >= time.time():
                sim_now = None  # backfill done, switch to live
                start, sent = time.time(), 0
                print("backfill done, going live", file=sys.stderr)
            now = sim_now if sim_now is not None else time.time()
            active = [u for u in users if idle_until.get(u, 0) <= now] or users
            user = rng.choice(active)
            payload = make_event(user, int(now * 1000), rng, args)
            if producer:
                producer.produce(args.topic, key=user.encode(), value=payload.encode())
                producer.poll(0)
            elif args.print_key:
                print(f"{user}\t{payload}", flush=True)
            else:
                print(payload, flush=True)
            if rng.random() < args.idle_prob:  # some idle gaps exceed the session gap
                idle_until[user] = now + rng.uniform(args.idle_min, args.idle_max)
            if sim_now is not None:
                sim_now += 1 / args.rate
                continue
            sent += 1
            time.sleep(max(0.0, start + sent / args.rate - time.time()))
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush(10)
    print(f"sent {sent} events", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
