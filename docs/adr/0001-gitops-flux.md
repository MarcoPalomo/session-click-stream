# ADR 0001 — GitOps with Flux

- **Status**: accepted (2026-12-21)
- **Context**: the platform must be reproducible on several environments
  (dev, prod) and every change to the cluster must be reviewable and
  revertible. The candidates were Argo CD and Flux.

## Decision

Flux v2, bootstrapped per environment on `gitops/bootstrap/<env>`.

## Rationale

| Need | Flux | Argo CD |
|---|---|---|
| Ordered rollout: CRDs → operators → Kafka → job | `dependsOn` + `wait` (kstatus health) on Kustomizations | Sync waves + custom health checks for CRs |
| Inject IaC outputs (bucket, IRSA ARN) | `postBuild.substituteFrom` ConfigMap, built-in | Needs a plugin or an extra templating layer |
| Continuous deployment of images | Image automation controllers, commits back to git | Argo CD Image Updater (separate project) |
| Footprint | Controllers only, no UI | API server + UI + Redis + repo server |
| Helm | Native `HelmRelease` with remediation, CRD upgrade policy | Renders Helm to plain manifests (no Helm release history) |

Argo CD's UI is a real advantage for demos and for teams new to Kubernetes.
Here the cluster is operated through git and the CLI, and the Weave GitOps /
Headlamp UIs remain an option.

## Consequences

- Layering: `platform/` holds the components (manifests + Helm values),
  `gitops/` holds only the wiring (sources, order, per-environment
  differences). A component can be applied without Flux (`kustomize build`).
- **Stateful resources are protected against pruning** (`kafka` and `flink`
  namespaces, Kafka cluster, topics): deleting a file must not delete data.
- **dev** follows `main` automatically (image automation commits to git);
  **prod** only changes through a pull request (manual promotion).
- Pulumi → Flux bridge: `make gitops-vars` renders a **committed** ConfigMap
  (no secrets in it). Alternative not chosen: have Pulumi write the ConfigMap
  directly into the cluster, which is simpler but leaves the cluster state
  out of git.
- Secrets (none yet) will go through SOPS + KMS, decrypted by kustomize-controller.
