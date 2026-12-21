#!/usr/bin/env bash
# Print every *committed* record of a topic to stdout (one JSON per line).
# Runs the console consumer inside a broker pod: works from a laptop without
# exposing Kafka (brokers advertise in-cluster addresses only).
#
#   scripts/dump_topic.sh clickstream.sessions > live.jsonl
set -euo pipefail

TOPIC="${1:?usage: $0 <topic> [idle_timeout_ms]}"
IDLE_MS="${2:-15000}"
NAMESPACE="${KAFKA_NAMESPACE:-kafka}"
POD="${KAFKA_POD:-clickstream-dual-role-0}"

# read_committed (default): never show records from aborted Flink transactions.
# ISOLATION=read_uncommitted shows them too (useful to explain exactly-once).
kubectl -n "$NAMESPACE" exec "$POD" -c kafka -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic "$TOPIC" \
  --from-beginning \
  --isolation-level "${ISOLATION:-read_committed}" \
  --timeout-ms "$IDLE_MS" 2>/dev/null || true
