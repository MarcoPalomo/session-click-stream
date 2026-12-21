#!/usr/bin/env bash
# Trigger a savepoint through the operator (FlinkStateSnapshot CR) and wait
# for its completion. Prints the savepoint path on success.
#
#   scripts/savepoint.sh [deployment] [namespace] [timeout_s]
set -euo pipefail

DEPLOYMENT="${1:-clickstream-sessions}"
NAMESPACE="${2:-flink}"
TIMEOUT="${3:-600}"
NAME="${DEPLOYMENT}-manual-$(date -u +%Y%m%d%H%M%S)"

state=$(kubectl -n "$NAMESPACE" get flinkdeployment "$DEPLOYMENT" -o jsonpath='{.status.jobStatus.state}')
if [[ "$state" != "RUNNING" ]]; then
  echo "error: job $DEPLOYMENT is '$state', expected RUNNING" >&2
  exit 1
fi

kubectl -n "$NAMESPACE" apply -f - <<EOF
apiVersion: flink.apache.org/v1beta1
kind: FlinkStateSnapshot
metadata:
  name: ${NAME}
  labels:
    app.kubernetes.io/name: ${DEPLOYMENT}
    trigger: manual
spec:
  backoffLimit: 1
  jobReference:
    kind: FlinkDeployment
    name: ${DEPLOYMENT}
  savepoint:
    formatType: CANONICAL     # portable across state backends / versions
    disposeOnDelete: false    # deleting the CR must not delete the data
    alreadyExists: false
EOF

echo "waiting for snapshot $NAME (timeout ${TIMEOUT}s)..." >&2
deadline=$((SECONDS + TIMEOUT))
while (( SECONDS < deadline )); do
  snap_state=$(kubectl -n "$NAMESPACE" get flinkstatesnapshot "$NAME" -o jsonpath='{.status.state}' 2>/dev/null || true)
  case "$snap_state" in
    COMPLETED)
      kubectl -n "$NAMESPACE" get flinkstatesnapshot "$NAME" -o jsonpath='{.status.path}{"\n"}'
      exit 0 ;;
    FAILED|ABANDONED)
      echo "error: snapshot $NAME is $snap_state" >&2
      kubectl -n "$NAMESPACE" get flinkstatesnapshot "$NAME" -o jsonpath='{.status.error}{"\n"}' >&2
      exit 1 ;;
  esac
  sleep 5
done
echo "error: timeout waiting for $NAME (last state: ${snap_state:-unknown})" >&2
exit 1
