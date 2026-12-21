#!/usr/bin/env bash
# Recompute sessions from the history retained in Kafka, with a second, bounded
# Flink job that runs NEXT TO the live one (blue/green reprocessing).
#
# The replay job is a copy of the live FlinkDeployment, with:
#   - no state (upgradeMode stateless) and its own HA id / checkpoints,
#   - STARTING_OFFSETS / STOP_AT  -> which slice of Kafka to read,
#   - its own output topic, consumer group and transactional id prefix,
#   - optionally another SESSION_GAP_MINUTES ("what if" analysis).
# It reads Kafka, closes every session when the bounded source ends, and FINISHES.
#
#   scripts/replay.sh                              # whole retention, same parameters
#   scripts/replay.sh --from -2h --to -10m         # relative to now (Kafka record time)
#   scripts/replay.sh --from 2026-12-21T09:00:00Z --gap 15
#   scripts/replay.sh --dry-run                    # print the manifest only
#   kubectl -n flink delete flinkdeployment clickstream-sessions-replay   # cleanup
set -euo pipefail

FROM=earliest
TO=latest
GAP=""
OUTPUT=clickstream.sessions.replay
SOURCE=clickstream-sessions
NAME=clickstream-sessions-replay
NAMESPACE=flink
DRY_RUN=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --from) FROM="$2"; shift 2 ;;
    --to) TO="$2"; shift 2 ;;
    --gap) GAP="$2"; shift 2 ;;
    --output) OUTPUT="$2"; shift 2 ;;
    --source) SOURCE="$2"; shift 2 ;;
    --name) NAME="$2"; shift 2 ;;
    -n|--namespace) NAMESPACE="$2"; shift 2 ;;
    --dry-run) DRY_RUN=true; shift ;;
    -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ "$DRY_RUN" == false ]] && kubectl -n "$NAMESPACE" get flinkdeployment "$NAME" >/dev/null 2>&1; then
  echo "error: $NAME already exists. Delete it first:" >&2
  echo "  kubectl -n $NAMESPACE delete flinkdeployment $NAME" >&2
  exit 1
fi

manifest=$(kubectl -n "$NAMESPACE" get flinkdeployment "$SOURCE" -o json | \
  FROM="$FROM" TO="$TO" GAP="$GAP" OUTPUT="$OUTPUT" NAME="$NAME" python3 -c '
import json, os, re, sys, time
from datetime import datetime, timezone

def spec(value, simple):
    v = value.strip()
    if v in simple:
        return v
    m = re.fullmatch(r"-(\d+)([smhd])", v)
    if m:
        secs = int(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)]
        return f"timestamp:{int((time.time() - secs) * 1000)}"
    if v.isdigit():
        return f"timestamp:{v}"
    dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return f"timestamp:{int(dt.timestamp() * 1000)}"

e = os.environ
d = json.load(sys.stdin)
name = e["NAME"]
labels = {k: v for k, v in d["metadata"].get("labels", {}).items()
          if not k.startswith("kustomize.toolkit.fluxcd.io")}
labels["clickstream/replay"] = "true"
spec_ = d["spec"]
job = spec_["job"]
job.update(upgradeMode="stateless", state="running")
for k in ("initialSavepointPath", "savepointTriggerNonce", "savepointRedeployNonce", "checkpointTriggerNonce"):
    job.pop(k, None)
spec_["flinkConfiguration"] = {k: v for k, v in spec_["flinkConfiguration"].items()
                               if not k.startswith("kubernetes.operator.periodic.")}
start, stop = spec(e["FROM"], {"earliest", "latest", "committed"}), spec(e["TO"], {"latest", "none"})
overrides = {
    "STARTING_OFFSETS": start,
    "STOP_AT": stop,
    "OUTPUT_TOPIC": e["OUTPUT"],
    "CONSUMER_GROUP": f"flink-{name}",
    "TRANSACTIONAL_ID_PREFIX": name,
}
if e["GAP"]:
    overrides["SESSION_GAP_MINUTES"] = e["GAP"]
container = next(c for c in spec_["podTemplate"]["spec"]["containers"] if c["name"] == "flink-main-container")
env = [x for x in container.get("env", []) if x["name"] not in overrides]
container["env"] = env + [{"name": k, "value": v} for k, v in overrides.items()]
out = {
    "apiVersion": d["apiVersion"],
    "kind": d["kind"],
    "metadata": {
        "name": name,
        "namespace": d["metadata"]["namespace"],
        "labels": labels,
        "annotations": {"clickstream/replay-from": start, "clickstream/replay-to": stop,
                        "clickstream/replay-of": d["metadata"]["name"]},
    },
    "spec": spec_,
}
print(json.dumps(out, indent=2))
')

if [[ "$DRY_RUN" == true ]]; then
  echo "$manifest"
  exit 0
fi
echo "$manifest" | kubectl apply -f -
cat >&2 <<EOF
replay job $NAME submitted. Follow it with:
  kubectl -n $NAMESPACE get flinkdeployment $NAME -w      # wait for job status FINISHED
then compare:
  scripts/dump_topic.sh clickstream.sessions > /tmp/live.jsonl
  scripts/dump_topic.sh $OUTPUT > /tmp/replay.jsonl
  scripts/compare_sessions.py /tmp/live.jsonl /tmp/replay.jsonl
EOF
