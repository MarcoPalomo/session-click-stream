# Roadmap — delivery slices

Each slice ends in a demoable state. ✅ done · ⏳ planned.

| # | Slice | Content | State |
|---|---|---|---|
| 1 | **Foundation** | PyFlink job + tests, FlinkDeployment CR, Pulumi (EKS/S3/IRSA), Strimzi KRaft, operator values, savepoint runbook | ✅ |
| 2 | **GitOps (Flux)** | Bootstrap per env, HelmRelease (Flink operator, Strimzi), ordered Kustomizations, overlays dev/prod, Pulumi outputs → `cluster-vars`, dev image automation, ADR 0001 | ✅ |
| 2b | **Local env + replay** | k3d path (Flux from a local OCI registry, 1-broker Kafka, hostPath state), bounded replay job, compare tooling | ✅ |
| 3 | **Helm chart** | `deploy/charts/flink-job` templating the CR (image, parallelism, bucket, IRSA) | ⏳ |
| 4 | **Metrics & SLO** | kube-prometheus-stack, PodMonitors (Flink 9249, operator 9999, Strimzi/Kafka exporter), Grafana dashboard, `docs/slo.md`, multi-window burn-rate alerts | ⏳ |
| 5 | **Logs** | Loki + Fluent Bit, JSON logs from JM/TM | ⏳ |
| 6 | **Traces (OpenTelemetry)** | See below | ⏳ |
| 7 | **CI** | Lint, tests, image build + scan, bump GitOps overlay | ⏳ |
| 8 | **Chaos & runbooks** | TM kill, broker kill, S3 deny → `taskmanager-oom.md`, `backpressure.md`, `checkpoint-recovery.md` | ⏳ |

---

## Slice 6 — distributed traces with OpenTelemetry

### Goal

Answer the questions metrics can't: *where did this session spend its
latency?* and *why did this checkpoint / this recovery take 4 minutes?*
Correlate the three signals in Grafana: metric → exemplar → trace → logs.

### Target architecture

```
gen_clickstream.py ──(OTLP)──┐
  span "produce", traceparent│in the payload
                             ▼
PyFlink job ─────(OTLP)──► OTel Collector ──► Tempo (S3) ──► Grafana
  span "session.close"       (OTel Operator)        ▲          │
  + links to each event      tail sampling          │          ├─ exemplars (Prometheus)
                             k8sattributes          │          └─ trace_id → Loki
Flink runtime ───(OTLP)──────┘                      │
  spans checkpoint / job init / recovery ───────────┘
```

### Three trace sources

1. **Flink system spans** (checkpointing, job initialization and recovery).
   Flink exposes them through a *trace reporter* (FLIP-384); an
   OpenTelemetry reporter exports them over OTLP. **To check**: is that
   reporter available in 1.20 or only from 2.x? If 2.x only, this phase
   becomes an *upgrade 1.20 → 2.x through a savepoint*: a real-world use of
   the [savepoint-upgrade](runbooks/savepoint-upgrade.md) runbook, worth
   showcasing.
2. **Application spans — producer**: `gen_clickstream.py` instrumented with
   the OTel Python SDK; one span per event, `traceparent` W3C injected **in the
   payload** (already an optional field of `ClickEvent`, parsed and tested).
3. **Application spans — Flink**: in `SummarizeSession`, one
   `session.close` span per emitted session, with **span links** to the
   events' contexts (fan-in N→1: links, not parent/child). Attributes:
   `user.id` (hashed), `session.event_count`, `session.converted`,
   watermark lag at emission time.

### Design points / trade-offs

| Topic | Decision | Why |
|---|---|---|
| Propagation | `traceparent` in the JSON payload, not in Kafka headers | PyFlink's value-only deserializer does not expose headers |
| Volume | Tail sampling in the Collector: 100 % errors + sessions > p99 latency + 5 % baseline | One span per event is too much at full volume |
| Python worker overhead | `BatchSpanProcessor`, exporter to the Collector's **node-local** agent (DaemonSet) | No synchronous network I/O on the hot path |
| Isolation | `tracing.py` module with no-op fallback when `OTEL_EXPORTER_OTLP_ENDPOINT` is unset | Unit tests and local runs need no OTel |
| Backend | Grafana Tempo, S3 storage (dedicated bucket, own IRSA role) | Cheap, native in Grafana, same IAM pattern as Flink |
| Prerequisite | cert-manager (needed by the OTel Operator) | Also enables the Flink operator's webhook (disabled today) |

### SLO enabled by traces

*End-to-end latency* = `session.close` span end − event `ts_ms` of the last
event in the session − session gap. Measured exactly per trace and aggregated
via span metrics (Collector `spanmetrics` connector) → Prometheus → SLO in
`docs/slo.md`.

### Planned deliverables

```
platform/cert-manager/            HelmRelease
platform/otel/
  operator-values.yaml            opentelemetry-operator
  collector-agent.yaml            OpenTelemetryCollector (DaemonSet): OTLP in, k8sattributes
  collector-gateway.yaml          OpenTelemetryCollector (Deployment): tail_sampling, spanmetrics → Tempo
platform/tracing/tempo-values.yaml
infra/pulumi/                     + Tempo bucket + IRSA role
jobs/.../src/clickstream/tracing.py  (+ tests: context extraction, no-op fallback)
platform/monitoring/dashboards/   Grafana panels: trace links, checkpoint spans
docs/adr/000N-otel-traces.md
docs/runbooks/trace-debugging.md  "a session is slow / a recovery is slow: use the traces"
```
