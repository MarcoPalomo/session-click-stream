# session-click-stream

Real-time **clickstream sessionization** on **Apache Flink (PyFlink)**, run the
way an SRE team would run it in production:

- **AWS EKS** provisioned with **Pulumi** (Python)
- **Kafka on Kubernetes** with **Strimzi** (KRaft, no ZooKeeper)
- **Flink Kubernetes Operator**: declarative jobs, HA, savepoint-based upgrades
- **GitOps with Flux**: ordered rollout, dev/prod environments, continuous
  deployment in dev, promotion by pull request in prod
- Exactly-once processing, **upgrades without state loss**, runbooks
- Observability: metrics, logs and **OpenTelemetry traces** (planned slices)

| Slice | State |
|---|---|
| 1. Foundation: job, CR, Pulumi, Strimzi, operator, savepoint runbook | OK |
| 2. GitOps with Flux | OK |
| 2b. Local environment on k3d (zero cost) + Kafka replay tooling | OK |
| 3–8. Helm chart, metrics/SLO, logs, OTel traces, CI, chaos | Pending [roadmap](docs/roadmap.md) |

---

## Table of contents

1. [Use case](#1-use-case)
2. [Architecture](#2-architecture)
3. [Key concepts and design choices](#3-key-concepts-and-design-choices)
   - [Flink on Kubernetes](#31-flink-on-kubernetes)
   - [Event time, watermarks, session windows](#32-event-time-watermarks-session-windows)
   - [State: checkpoints vs savepoints](#33-state-checkpoints-vs-savepoints)
   - [Exactly-once, end to end](#34-exactly-once-end-to-end)
   - [High availability and failure handling](#35-high-availability-and-failure-handling)
   - [Upgrading a stateful job](#36-upgrading-a-stateful-job)
   - [Kafka with Strimzi](#37-kafka-with-strimzi)
   - [IRSA: AWS permissions for pods](#38-irsa-aws-permissions-for-pods)
   - [Storage: EBS CSI and S3](#39-storage-ebs-csi-and-s3)
   - [Infrastructure as code with Pulumi](#310-infrastructure-as-code-with-pulumi)
   - [GitOps with Flux](#311-gitops-with-flux)
   - [Replay: what Kafka gives that Flink cannot](#312-replay-what-kafka-gives-that-flink-cannot)
4. [Repository layout](#4-repository-layout)
5. [Getting started](#5-getting-started)
6. [Configuration reference](#6-configuration-reference)
7. [Operations](#7-operations)
8. [Security](#8-security)
9. [Cost](#9-cost)
10. [Known limitations / to validate](#10-known-limitations--to-validate)

---

## 1. Use case

An e-commerce site emits one event per user interaction. The product team
wants **sessions**: what a user did during one visit, how long it lasted,
where they entered and left, and whether they bought something.

**Rule**: a session ends after **30 minutes without any event** from that user
(the usual web-analytics definition). Sessions are computed on **event time**
(when the click happened), not on arrival time, so that a delayed or replayed
stream gives the same result.

### Input — topic `clickstream.events`

```json
{
  "event_id": "091570bf-a16e-4219-975f-fc4b3b9365b3",
  "user_id": "user-00042",
  "ts_ms": 1766300000000,
  "page": "/p/42",
  "event_type": "click",
  "traceparent": "00-4bf92f35…-00f067aa…-01"
}
```

`event_type` ∈ `page_view | click | add_to_cart | purchase`. `traceparent` is
optional (W3C trace context, used by the OTel slice). Records keyed by `user_id`.

### Output — topic `clickstream.sessions`

```json
{
  "user_id": "user-00042",
  "session_start_ms": 1766300000000,
  "session_end_ms": 1766300540000,
  "duration_s": 540.0,
  "event_count": 5,
  "distinct_pages": 4,
  "landing_page": "/home",
  "exit_page": "/checkout",
  "converted": true
}
```

### Data-quality rules

| Situation | Behaviour |
|---|---|
| Malformed JSON, missing field, unknown `event_type`, invalid timestamp | Dropped and counted in metric `clickstream_events_malformed` (a "poison pill" never crashes the job) |
| Event up to 10 s out of order | Placed in the right session (watermark bound) |
| Event later than the watermark | Dropped by the window (to be routed to a side output in a later slice) |
| A Kafka partition goes silent | Excluded from the watermark after 1 min (`idleness`), so the job does not stall |

The business logic lives in
[sessionize.py](jobs/pyflink-clickstream-sessions/src/clickstream/sessionize.py)
and has **no Flink dependency**: it is unit-tested with plain pytest, without a
JVM.

---

## 2. Architecture

### Runtime (data plane)

```
                     ┌──────────────────────────── EKS cluster ────────────────────────────┐
                     │                                                                      │
 gen_clickstream.py ─┼─► Kafka (Strimzi, KRaft, 3 brokers / 3 AZs)                          │
 (or real producers) │      clickstream.events (6 partitions, RF 3)                         │
                     │              │                                                       │
                     │              ▼                                                       │
                     │   FlinkDeployment "clickstream-sessions"  (namespace flink)          │
                     │   ┌──────────────┐     ┌───────────────────────────────┐             │
                     │   │ JobManager   │────►│ TaskManagers (PyFlink workers)│             │
                     │   │ (HA: k8s     │     │ parse → watermarks → keyBy    │             │
                     │   │  leader      │     │ → session window → summarize  │             │
                     │   │  election)   │     │ state: RocksDB (local disk)   │             │
                     │   └──────┬───────┘     └──────────────┬────────────────┘             │
                     │          │ HA metadata                │ checkpoints every 60 s      │
                     │          │                            │                             │
                     │          │       clickstream.sessions ◄┘ (Kafka transactions)       │
                     │          │                                                          │
                     └──────────┼──────────────────────────────────────────────────────────┘
                                ▼   IRSA (pod → IAM role → S3, no static keys)
                     S3 bucket: checkpoints/  savepoints/  ha/
```

### Control plane (how things get deployed)

```
 developer ──git push──► GitHub repo ◄──────── Flux image automation (dev: new image → commit)
                              │
                              │ pull (Flux source-controller)
                              ▼
 ┌──────────── Flux in the cluster ──────────────────────────────────────────────┐
 │ infra-base ─┬─► strimzi-operator ──► kafka ─────────┐                          │
 │             └─► flink-operator ─────────────────────┴─► clickstream-sessions   │
 └───────────────────────────────────────────────────────────────────────────────┘
                              ▲
 Pulumi (EKS, S3, IAM) ──outputs──► cluster-vars ConfigMap (committed in git)
```

### Layers

| Layer | Tool | Directory | Owns |
|---|---|---|---|
| Cloud infrastructure | Pulumi | `infra/pulumi/` | VPC, EKS, node group, S3 bucket, IAM roles |
| Cluster components | Helm + manifests | `platform/` | Flink operator, Strimzi, Kafka cluster, topics |
| Workload | PyFlink + CR | `jobs/` | Job code, image, `FlinkDeployment` |
| Delivery | Flux | `gitops/` | Order, environments, image promotion |
| Knowledge | Markdown | `docs/` | ADRs, runbooks, roadmap, SLOs |

---

## 3. Key concepts and design choices

### 3.1 Flink on Kubernetes

A Flink job runs on two kinds of processes:

- **JobManager (JM)**: the coordinator. Schedules tasks, triggers
  checkpoints, handles failures. One active JM per job.
- **TaskManagers (TM)**: the workers. Each offers *slots*; each slot runs one
  parallel instance of the pipeline. With PyFlink, every TM also starts
  Python worker processes that run the user functions; the JVM and Python
  exchange records in batches (`python.fn-execution.bundle.size`).

The job runs in **Application mode**: one Flink cluster per job, created and
destroyed with it. Jobs are isolated from each other (a bad job cannot take a
shared cluster down) and each one can be upgraded independently.

The **Flink Kubernetes Operator** turns this into a Kubernetes API:

| Custom resource | Role |
|---|---|
| `FlinkDeployment` | Desired state of a job: image, resources, Flink config, parallelism, `state: running/suspended`, upgrade mode. The operator creates the JM/TM pods and reconciles every change. |
| `FlinkStateSnapshot` | A savepoint or checkpoint as a first-class object: trigger it with `kubectl apply`, follow its `status`, keep a history. Used by [scripts/savepoint.sh](scripts/savepoint.sh). |

Without the operator, upgrading a stateful job means scripting
*savepoint → cancel → redeploy → restore* by hand. With it, you change the
spec and the operator runs that sequence.

### 3.2 Event time, watermarks, session windows

- **Event time**: each record carries its own timestamp (`ts_ms`). Results do
  not depend on ingestion speed: a replay from 3 days ago gives the same
  sessions as the live run.
- **Watermark**: Flink's statement that "no event older than T should still
  arrive". Here T = max timestamp seen − **10 s** (bounded out-of-orderness).
  A window can only close once the watermark has passed its end.
- **Idleness**: the watermark is the minimum across all source partitions. A
  partition without traffic would hold it back forever; after 1 minute of
  silence it is ignored.
- **Session window**: a window per key (`user_id`) that extends as long as
  events keep coming less than **gap** (30 min) apart. When the watermark
  passes *last event + gap*, the window fires and `SummarizeSession` emits a
  summary.

Trade-off: a larger out-of-orderness bound tolerates more delay but makes
every session close later (end-to-end latency = gap + bound + processing).

### 3.3 State: checkpoints vs savepoints

Open sessions are **state**: for each active user, the events of the current
window. The **RocksDB** state backend keeps it on the TM's local disk (so it
can exceed memory) and snapshots it to S3.

| | Checkpoint | Savepoint |
|---|---|---|
| Purpose | Automatic recovery after a failure | Planned operations: upgrade, rescale, migration, rollback point |
| Triggered by | Flink, every 60 s | A human or the operator (upgrade, `periodic.savepoint.interval`) |
| Format | Backend-specific, **incremental** (only changed RocksDB files are uploaded) | **Canonical**: portable across backends and versions |
| Lifetime | Flink keeps the last 3 (`num-retained`) | Kept until explicitly deleted |
| S3 prefix | `checkpoints/` | `savepoints/` |

Settings worth knowing in [flinkdeployment.yaml](jobs/pyflink-clickstream-sessions/flinkdeployment.yaml):
`min-pause: 30s` (the job always has time to process between two
checkpoints), `timeout: 10min`, `tolerable-failed-checkpoints: 3` (an S3 blip
does not restart the job), `RETAIN_ON_CANCELLATION` (cancelling a job keeps its
last checkpoint, as a last resort).

### 3.4 Exactly-once, end to end

"Exactly-once" means every input event affects the output **once**, even
across crashes and restarts. Three parts work together:

1. **Source**: Kafka offsets are stored *in the checkpoint*, together with the
   window state. On restore, Flink rewinds to the offsets matching the state.
2. **State**: restored atomically from the same checkpoint.
3. **Sink**: the Kafka sink writes inside a **Kafka transaction** that is only
   committed when the checkpoint completes (two-phase commit). After a crash,
   uncommitted output is aborted and recomputed.

Consequences you must know:
- Consumers of `clickstream.sessions` must read with
  `isolation.level=read_committed`, otherwise they also see aborted data.
- Output becomes visible **once per checkpoint** (up to 60 s of extra latency).
- `transaction.timeout.ms` (15 min) must be longer than the checkpoint interval
  plus the worst recovery time; the broker's `transaction.max.timeout.ms` is
  set to the same value in [kafka-cluster.yaml](platform/kafka/kafka-cluster.yaml).
- Each operator has a stable **`uid`** in [job.py](jobs/pyflink-clickstream-sessions/src/clickstream/job.py):
  it is the key used to map saved state back to operators after a code change.

### 3.5 High availability and failure handling

| Failure | What happens |
|---|---|
| TaskManager pod dies | JM restarts the tasks from the last checkpoint, on a new TM. Restarts back off exponentially (1 s → 2 min) so a crash loop does not hammer Kafka and S3. |
| JobManager pod dies | **Kubernetes HA**: JM metadata (job graph, pointer to latest checkpoint) is in S3 (`ha/`), and leadership is held in Kubernetes ConfigMaps. The new JM reads them and resumes. No ZooKeeper needed. In prod, a second JM is on standby and takes over without waiting for a pod restart. |
| Checkpoints stop progressing while the job looks "RUNNING" | The operator's health check (`checkpoint-progress.enabled`) detects it and restarts the job. |
| Node or AZ loss | Kafka brokers are spread across nodes (anti-affinity) and AZs (`rack` awareness); with RF 3 and `min.insync.replicas` 2, one broker can be lost without data loss or downtime. |

### 3.6 Upgrading a stateful job

The operator supports three `upgradeMode`s:

| Mode | Behaviour | Used here? |
|---|---|---|
| `stateless` | Redeploy from scratch, state lost | No |
| `last-state` | Restart from the latest checkpoint (fast, needs HA metadata) | Fallback only |
| `savepoint` | Stop with a savepoint, redeploy, restore | **Yes** |

`allowNonRestoredState: false` makes the job **refuse to start** if some saved
state no longer matches an operator (a renamed `uid`, for instance), instead
of dropping it silently. Full procedure and rollback:
[docs/runbooks/savepoint-upgrade.md](docs/runbooks/savepoint-upgrade.md).

### 3.7 Kafka with Strimzi

**Strimzi** is a Kubernetes operator for Kafka: brokers, topics and users
become custom resources (`Kafka`, `KafkaNodePool`, `KafkaTopic`), and the
operator handles rolling restarts, certificates and configuration changes.

- **KRaft**: Kafka's built-in Raft consensus replaces ZooKeeper, so there is one
  system less to run. Here the 3 nodes are both *controllers* and *brokers*
  (`KafkaNodePool` with both roles), which is fine at this size. A larger
  cluster would split them.
- **Topics as code**: `KafkaTopic` resources are reconciled by the Topic
  Operator; `auto.create.topics.enable: false` makes sure no typo creates a
  topic.
- **Durability**: RF 3, `min.insync.replicas: 2`, producers with
  `acks=all` (idempotent producer in the generator).
- 6 partitions on the input topic means a maximum useful source parallelism of
  6; prod runs 4.

### 3.8 IRSA: AWS permissions for pods

**The problem.** Flink pods must read and write the S3 bucket. The classic
options are bad:

- **Static access keys** in a Kubernetes Secret: long-lived credentials that
  leak, need rotation, and end up in places they shouldn't.
- **The EC2 node's IAM role**: every pod on the node (Kafka, Grafana, anything)
  gets the same S3 access. No isolation, no least privilege.

**IRSA (IAM Roles for Service Accounts)** gives an IAM role to **one
Kubernetes ServiceAccount**, with short-lived credentials and no secret to
manage.

**How it works**, step by step:

```
 ┌──────────── EKS ────────────┐                         ┌──────── AWS ─────────┐
 │ 1. Pod "flink-jm" uses       │                         │                      │
 │    SA flink/flink, annotated │                         │                      │
 │    eks.amazonaws.com/role-arn│                         │                      │
 │                              │                         │                      │
 │ 2. EKS pod-identity webhook  │                         │                      │
 │    mutates the pod:          │                         │                      │
 │    - projected token volume  │                         │                      │
 │      (JWT signed by the      │                         │                      │
 │      cluster's OIDC issuer,  │                         │                      │
 │      aud=sts.amazonaws.com,  │                         │                      │
 │      sub=system:service-     │                         │                      │
 │      account:flink:flink)    │                         │                      │
 │    - env AWS_ROLE_ARN,       │  3. AssumeRoleWith      │ STS checks:          │
 │      AWS_WEB_IDENTITY_       │     WebIdentity(JWT) ──►│ - JWT signature via  │
 │      TOKEN_FILE              │                         │   the IAM OIDC       │
 │                              │  4. temporary creds ◄── │   provider           │
 │ 5. AWS SDK in the pod reads  │     (1 h, auto-renewed) │ - trust policy       │
 │    those env vars and calls  │                         │   (sub + aud match)  │
 │    S3 with the temp creds ───┼────────────────────────►│ S3 bucket            │
 └──────────────────────────────┘                         └──────────────────────┘
```

What each piece is, and where it is defined:

| Piece | Where |
|---|---|
| **OIDC provider**: tells IAM to trust tokens signed by this cluster | Pulumi, `create_oidc_provider=True` |
| **IAM role** with a **trust policy** limited to *this* SA in *this* namespace | Pulumi, `irsa_trust("flink", "flink")` |
| **Permission policy**: List on the bucket, Get/Put/Delete on its objects, nothing else | Pulumi, `{name}-flink-s3` |
| **ServiceAccount annotation** `eks.amazonaws.com/role-arn` | Flink operator values (`jobServiceAccount`), ARN injected by Flux from `cluster-vars` |
| **Pods use that SA** | `spec.serviceAccount: flink` in the `FlinkDeployment` |

The trust policy is what makes it least-privilege: a token from any other
ServiceAccount (even in the same namespace) is rejected by STS.

```json
"Condition": {
  "StringEquals": {
    "oidc.eks.eu-west-3.amazonaws.com/id/<ID>:sub": "system:serviceaccount:flink:flink",
    "oidc.eks.eu-west-3.amazonaws.com/id/<ID>:aud": "sts.amazonaws.com"
  }
}
```

The same pattern gives the **EBS CSI driver** its own role
(`kube-system:ebs-csi-controller-sa`, AWS-managed policy for volumes only).

**Checking it works:**

```bash
kubectl -n flink get sa flink -o jsonpath='{.metadata.annotations}'; echo
JM=$(kubectl -n flink get pod -l component=jobmanager -o name | head -1)
kubectl -n flink exec "$JM" -- env | grep -E 'AWS_ROLE_ARN|AWS_WEB_IDENTITY_TOKEN_FILE'
kubectl -n flink logs "$JM" | grep -iE 'checkpoint.*completed|AccessDenied|WebIdentity'
```

**Common pitfalls:**

| Symptom | Cause |
|---|---|
| No `AWS_ROLE_ARN` in the pod | The annotation was added after the pod was created: the webhook only mutates at creation → restart the pods |
| `Not authorized to perform sts:AssumeRoleWithWebIdentity` | `sub` mismatch (namespace or SA name) or wrong OIDC issuer in the trust policy |
| `AccessDenied` from S3 | Role assumed fine, permission policy too narrow (wrong bucket ARN, missing `/*`) |
| Pod falls back to the node role | The SDK credential chain does not include web identity (old or shaded SDK, see [§10](#10-known-limitations--to-validate)) |

**Why not EKS Pod Identity?** It is the newer mechanism (no OIDC provider per
cluster, simpler association API). But it requires recent AWS SDKs
(container credentials provider), and Flink's S3 filesystem plugins bundle
their own, older, shaded SDK. IRSA works with any SDK that supports web
identity, so it is the safer choice for Flink today.

### 3.9 Storage: EBS CSI and S3

- **Kafka** needs block volumes that survive pod restarts: EBS `gp3`
  volumes through the **EBS CSI driver** (EKS add-on), StorageClass
  `WaitForFirstConsumer` (the volume is created in the AZ where the broker is
  scheduled), `Retain` (deleting a PVC does not delete the data).
- **Flink state** goes to **S3**: one bucket per environment, versioned,
  KMS-encrypted, public access blocked. The lifecycle rule only removes
  *non-current* versions and unfinished multipart uploads. Current objects are
  never expired by age, because incremental checkpoints reuse files written
  long ago: expiring them would corrupt the latest checkpoint.

### 3.10 Infrastructure as code with Pulumi

Pulumi describes the AWS resources in **Python**, the same language as the
job. Loops, functions (`irsa_trust()`) and typed outputs replace HCL. One
**stack** per environment (`Pulumi.dev.yaml`, `Pulumi.prod.yaml`) holds the
differences: instance size, NAT gateway per AZ in prod.

Stack outputs (`state_bucket`, `flink_irsa_role_arn`, …) are the contract with
the Kubernetes layer: `make gitops-vars` writes them into a ConfigMap
committed in git, where Flux picks them up.

### 3.11 GitOps with Flux

**GitOps**: the git repository is the single source of truth for what runs in
the cluster. A controller *inside* the cluster pulls the repository and
converges the cluster to it, continuously. Nobody runs `kubectl apply` in
day-to-day operations.

What it brings here:
- **Audit and rollback**: every change, including each deployment, is a
  commit. Rolling back = `git revert`.
- **Drift correction**: a manual change in the cluster is undone at the next
  reconciliation.
- **Ordering**: Flux Kustomizations declare `dependsOn` and wait until
  their resources are healthy, so CRDs always exist before the CRs that use
  them, and the job only starts once Kafka is `Ready`.
- **Environments**: dev and prod share the same base, and differ by small
  Kustomize patches (parallelism, resources, standby JM).
- **Promotion**: dev deploys each `main` build automatically (Flux image
  automation commits the new tag); prod changes only through a pull request.
- **Data safety**: the `kafka` and `flink` namespaces, the Kafka cluster and
  the topics are excluded from pruning. Deleting a file must never delete data.

Details: [gitops/README.md](gitops/README.md). Why Flux over Argo CD:
[ADR 0001](docs/adr/0001-gitops-flux.md).

### 3.12 Replay: what Kafka gives that Flink cannot

Flink keeps **state** (open sessions, aggregates), never the raw input. Once
an event has been folded into a session and the session emitted, Flink cannot
read that event again. **Kafka keeps the log**: every event stays on disk for
the retention period (7 days on `clickstream.events`), at a known offset,
readable again by any consumer.

The two work together at two levels:

| Level | Who decides | What happens |
|---|---|---|
| **Recovery** (automatic) | Flink | After a failure, Flink restores the last checkpoint and asks Kafka to re-deliver from the offsets stored in it. Without a replayable source, checkpoints could not give exactly-once. |
| **Reprocessing** (on demand) | Operator / product team | A second, bounded job reads a slice of the history again (`STARTING_OFFSETS`, `STOP_AT`) with fixed code or new parameters, and writes to `clickstream.sessions.replay` next to the live output. Results are compared before anything switches. |

Because sessions are computed on **event time**, replaying the same input with
the same parameters reproduces the same sessions. Exceptions are events that
were late relative to the watermark, whose fate depends on arrival order, and
sessions still open at the end of the slice.

```bash
make replay                               # same parameters: determinism check
make replay REPLAY_ARGS="--gap 2"         # "what if" the session gap were 2 min
make compare                              # live vs replay, side by side
kubectl -n flink delete flinkdeployment clickstream-sessions-replay
```

Limits: the replay horizon is the topic retention (tiered storage extends it).
`STARTING_OFFSETS=timestamp:` uses Kafka record time (produce time), not the
event time in the payload. Downstream consumers need a plan to switch to
recomputed results (new topic, or idempotent upserts keyed by session).

---

## 4. Repository layout

```
session-click-stream/
├── README.md
├── Makefile                          # `make help` lists every target
├── docs/
│   ├── roadmap.md                    # delivery slices, OTel traces design
│   ├── adr/0001-gitops-flux.md       # architecture decision records
│   └── runbooks/savepoint-upgrade.md # operational procedures
├── infra/pulumi/                     # AWS: VPC, EKS, EBS CSI, S3, IRSA
│   ├── __main__.py
│   └── Pulumi.{yaml,dev.yaml,prod.yaml}
├── platform/                         # cluster components (GitOps-agnostic)
│   ├── flink-operator/               #   HelmRelease + values
│   ├── strimzi-operator/             #   HelmRelease + values
│   ├── kafka/                        #   StorageClass, Kafka, node pool, topics
│   └── kafka-local/                  #   k3d variant: 1 broker, RF 1
├── gitops/                           # Flux wiring
│   ├── bootstrap/{dev,prod,local}/   #   entry point per cluster
│   ├── infrastructure/               #   namespaces, Helm repositories
│   ├── apps/clickstream-sessions/    #   app base
│   └── overlays/{dev,prod,local}/    #   per-environment patches
├── jobs/pyflink-clickstream-sessions/
│   ├── src/clickstream/              # events.py, sessionize.py, config.py (pure), job.py (Flink wiring)
│   ├── tests/
│   ├── Dockerfile
│   ├── flinkdeployment.yaml
│   └── pyproject.toml
└── scripts/
    ├── gen_clickstream.py            # synthetic events (late + malformed included)
    ├── savepoint.sh                  # FlinkStateSnapshot + wait
    ├── render_cluster_vars.sh        # Pulumi outputs → cluster-vars ConfigMap
    ├── replay.sh                     # bounded replay job next to the live one
    ├── dump_topic.sh                 # read_committed dump of a topic, via a broker pod
    └── compare_sessions.py           # live vs replay: stats, diff, duplicates
```

---

## 5. Getting started

### Prerequisites

| Tool | For |
|---|---|
| Python 3.10+ | Tests, generator, Pulumi program |
| kustomize, kubectl | Offline validation, cluster access |
| Pulumi CLI + AWS credentials | Infrastructure |
| flux CLI + GitHub token (`GITHUB_TOKEN`) | Bootstrap |
| Docker | Job image |

### Offline checks (2 min)

```bash
make test             # sessionization unit tests, no JVM
make gen-dry          # 10 s of synthetic events on stdout
make gitops-validate  # kustomize build of every path Flux reconciles
```

### Local cluster on k3d (zero cost, ~10 min)

The whole stack (Flux, Strimzi, the Flink operator and the job) runs on the
laptop. Differences from EKS are limited to `gitops/bootstrap/local`,
`gitops/overlays/local` and `platform/kafka-local`:

| | EKS | k3d |
|---|---|---|
| Flux source | GitHub repository | OCI artifact pushed to a local registry (`make local-sync`), no GitHub needed |
| Kafka | 3 brokers, gp3, RF 3 | 1 broker, `local-path`, RF 1 |
| Flink state | S3 through IRSA | Laptop directory `.local/flink-state`, mounted on every k3d node |
| Job image | Registry, image automation | Built locally, `k3d image import` |
| Session gap | 30 min | 5 min (sessions close during a demo) |

Requirements: Docker (≈ 10 GB RAM free), k3d, kubectl, flux CLI.

```bash
make local-up          # k3d cluster (1 server + 2 agents), registry, Flux
make local-image       # build the PyFlink image, load it into k3d
make local-sync        # push the manifests; Flux deploys operators → Kafka → job
make local-status      # until every Kustomization is Ready and the job RUNNING
make local-gen         # 2 h of simulated history, then live traffic (Ctrl-C)
make local-ui          # Flink UI on http://localhost:8081
make replay && make compare
make local-down
```

After a change in the repository: `make local-sync` (manifests) or
`make local-image` + restart of the job (code).

### Full deployment on AWS

```bash
# 1. Infrastructure (~15 min)
make pulumi-up ENV=dev
make kubeconfig ENV=dev && export KUBECONFIG=~/.kube/session-click-stream-dev

# 2. Wire infrastructure outputs into GitOps
make gitops-vars ENV=dev
git add gitops/bootstrap/dev/cluster-vars.yaml && git commit -m "chore(dev): cluster vars" && git push

# 3. Hand the cluster to Flux (operators, Kafka, then the job)
make flux-bootstrap ENV=dev GITHUB_OWNER=<github-user>
make flux-status      # wait until every Kustomization is Ready

# 4. Feed it (through a broker pod: brokers advertise in-cluster addresses,
#    so a port-forward to the bootstrap service is not enough)
make local-gen GEN_ARGS="--rate 200"

# 5. Watch it
kubectl -n flink get flinkdeployment clickstream-sessions
kubectl -n flink port-forward svc/clickstream-sessions-rest 8081   # Flink UI

# 6. Tear down (cost!)
make pulumi-destroy ENV=dev
```

---

## 6. Configuration reference

### Job (environment variables in the `FlinkDeployment` pod template)

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `clickstream-kafka-bootstrap.kafka:9092` | Strimzi bootstrap service |
| `INPUT_TOPIC` / `OUTPUT_TOPIC` | `clickstream.events` / `clickstream.sessions` | |
| `CONSUMER_GROUP` | `flink-clickstream-sessions` | Offsets are in Flink state; the group is used for lag monitoring |
| `SESSION_GAP_MINUTES` | `30` | Inactivity that closes a session |
| `MAX_OUT_OF_ORDERNESS_SECONDS` | `10` | Watermark bound |
| `STARTING_OFFSETS` | `committed` | Only without state to restore: `committed`, `earliest`, `latest`, `timestamp:<ms>` |
| `STOP_AT` | `none` | `none` (unbounded), `latest`, `timestamp:<ms>`: bounded replay, the job then finishes |
| `TRANSACTIONAL_ID_PREFIX` | `clickstream-sessions` | Must be unique per job writing to Kafka (replay jobs get their own) |

### Pulumi stack config

| Key | dev | prod |
|---|---|---|
| `aws:region` | eu-west-3 | eu-west-3 |
| `k8sVersion` | 1.32 | 1.32 |
| `nodeInstanceType` | m6i.large | m6i.xlarge |
| `nodeDesiredCount` | 3 | 3 |
| `natStrategy` | Single | OnePerAz |
| `vpcCidr` | 10.42.0.0/16 | 10.42.0.0/16 |

### Per-environment job settings

See the table in [gitops/README.md](gitops/README.md#environment-differences).

---

## 7. Operations

| Task | How |
|---|---|
| Upgrade the job | Change the image tag (dev: automatic, prod: PR), see [runbook](docs/runbooks/savepoint-upgrade.md) |
| Take a savepoint | `make savepoint` |
| Roll back | `git revert` the deploy commit; restore from a savepoint if needed (runbook) |
| Reprocess history | `make replay REPLAY_ARGS="..."` then `make compare` ([§3.12](#312-replay-what-kafka-gives-that-flink-cannot)) |
| Rescale | Change `parallelism` in the overlay (savepoint upgrade, state is redistributed by key groups) |
| Pause deployments during an incident | `flux suspend kustomization clickstream-sessions` |
| Force a sync | `make flux-reconcile` |
| What is failing? | `make flux-status`, `kubectl -n flink describe flinkdeployment clickstream-sessions` |

Planned runbooks: TaskManager OOM, backpressure, checkpoint recovery (slice 8).

---

## 8. Security

- No static AWS credentials anywhere: IRSA for Flink and EBS CSI.
- One IAM role per workload, limited to one ServiceAccount and one bucket.
- S3: KMS encryption, versioning, public access blocked.
- Worker nodes in private subnets, no public IP.
- Images run as the non-root `flink` user.
- Nothing secret in git (`cluster-vars` only holds names and ARNs). Secrets,
  when needed, will use SOPS + KMS.
- Not yet: Kafka TLS/SCRAM, NetworkPolicies, image signing (CI slice).

## 9. Cost

EKS control plane + 3 × m6i.large + NAT gateway + EBS ≈ **10 €/day** in
eu-west-3 (dev). Run `make pulumi-destroy` after each session. The S3 bucket
is not force-deleted: empty it first, on purpose.

## 10. Known limitations / to validate

| Item | Status |
|---|---|
| S3 credentials provider class for the shaded SDK in `flink-s3-fs-hadoop` (`fs.s3a.aws.credentials.provider`) | To validate on the first deployment |
| Pinned versions (Flink 1.20.1, operator 1.13.0, Strimzi 0.45.0, Kafka 3.9.0) | To check against the latest releases before deploying |
| `ghcr.io/CHANGEME` registry path | To replace before bootstrap (CI slice) |
| Late events beyond the watermark are dropped silently | Side output + metric planned |
| Flink operator webhook disabled | Enabled with cert-manager in the OTel slice |
| Pulumi program not run yet (`pulumi preview`) | Needs AWS credentials |
| Local path (`make local-*`) not run end to end yet | Needs the flux CLI; registry reachability from pods via `host.k3d.internal` to confirm |
