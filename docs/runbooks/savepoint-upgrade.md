# Runbook — upgrade a stateful job without losing state

**Scope**: `clickstream-sessions` (FlinkDeployment, `upgradeMode: savepoint`).
**When**: new image, code change, parallelism change, Flink config change.
**Risk**: losing in-flight sessions (open windows) or emitting duplicates.

## How it works

With `upgradeMode: savepoint`, when the spec changes the operator:
1. suspends the job with a savepoint (stop-with-savepoint);
2. redeploys with the new spec;
3. restores from that savepoint.

Exactly-once holds end to end: Kafka offsets and window state live in the same
savepoint, and the Kafka sink transactions are committed on checkpoint.

## Pre-checks (≈ 5 min)

| Check | Command / signal | Expected |
|---|---|---|
| Job healthy | `kubectl -n flink get flinkdeployment clickstream-sessions` | `JOB STATUS = RUNNING`, `LIFECYCLE = STABLE` |
| Recent checkpoints succeed | Flink UI → Checkpoints, or `flink_jobmanager_job_lastCheckpointDuration` | Last one < 2 min old |
| No heavy backpressure | Flink UI → Backpressure | `OK` / `LOW` — otherwise savepoint may time out, see [backpressure.md](backpressure.md) |
| Operator uids unchanged | Code review: every `.uid(...)` in `job.py` | No renamed or removed uid |
| Safety savepoint | `make savepoint` | Prints an `s3://…/savepoints/…` path — **write it down** |

> ⚠️ Renaming or removing a stateful operator's `uid` makes its state
> unmappable. The CR sets `allowNonRestoredState: false`, so the job will refuse
> to start rather than silently drop state. That is intended.

## Procedure

1. Bump the image tag (GitOps: commit to `gitops/overlays/<env>`; before the
   Flux phase: edit `spec.image` and `kubectl apply`).
2. Follow the operator:
   ```bash
   kubectl -n flink get flinkdeployment clickstream-sessions -w
   kubectl -n flink get events --field-selector involvedObject.name=clickstream-sessions -w
   ```
   Expected: `UPGRADING` → `DEPLOYED` → `STABLE`, job `RUNNING`.
3. Check the restore:
   ```bash
   kubectl -n flink get flinkdeployment clickstream-sessions \
     -o jsonpath='{.status.jobStatus.upgradeSavepointPath}{"\n"}'
   ```
   Flink UI → Checkpoints → *Latest Restore* must show that savepoint.

## Post-checks (15 min)

- First checkpoint after restore succeeds.
- Consumer lag on `clickstream.events` returns to baseline.
- `clickstream_events_malformed` rate unchanged (new code not rejecting valid events).
- Sessions keep flowing in `clickstream.sessions` (consumer with `read_committed`).

## Rollback

1. Revert the image tag (git revert in the overlay).
2. If the new version already took checkpoints with incompatible state, restore
   explicitly from the safety savepoint noted in pre-checks:
   ```yaml
   spec:
     job:
       initialSavepointPath: s3://<bucket>/savepoints/savepoint-xxxx
       savepointRedeployNonce: <increment>
   ```
   `savepointRedeployNonce` forces a redeploy from `initialSavepointPath`
   instead of the latest state.

## Failure modes

| Symptom | Likely cause | Action |
|---|---|---|
| Savepoint times out during upgrade | Backpressure, S3 throttling | Operator falls back to last checkpoint (`last-state-fallback.enabled`). Check S3 errors in JM logs |
| `Cannot map checkpoint/savepoint state for operator` | uid changed | Restore the old uid, or knowingly set `allowNonRestoredState: true` (state loss) |
| Job `RESTARTING` loop after upgrade | Bug in new code | Rollback (above) |
| `ProducerFencedException` at startup | Expected while old transactions are aborted | Transient; escalate if > 5 min |
