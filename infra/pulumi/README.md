# infra/pulumi — EKS + Flink state backend

| Resource | Why |
|---|---|
| VPC, 3 AZs, private nodes, single NAT | Cheap demo; `ONE_PER_AZ` NAT for prod |
| EKS + managed node group (m6i.large × 3) | Room for 3 Kafka brokers + JM + 2 TMs + monitoring |
| OIDC provider | Required for IRSA |
| EBS CSI addon (IRSA) | Strimzi persistent volumes |
| S3 bucket (versioned, KMS, public access blocked) | Checkpoints, savepoints, HA metadata |
| IAM role `flink` (IRSA, scoped to `flink:flink` SA) | Least privilege: one bucket only |

**Lifecycle rule**: only noncurrent versions and unfinished multipart uploads are
expired. Current objects are never aged out because incremental RocksDB
checkpoints share files across checkpoints.

## Usage

```bash
cd infra/pulumi
python3 -m venv venv && venv/bin/pip install -r requirements.txt
pulumi stack select dev || pulumi stack init dev
pulumi preview
pulumi up
pulumi stack output kubeconfig --show-secrets > ~/.kube/session-click-stream-dev
```

Outputs `state_bucket` and `flink_irsa_role_arn` are injected into the GitOps
layer (Flux `postBuild.substitute`).

**Cost**: EKS control plane + 3 × m6i.large + NAT ≈ 10 €/day in eu-west-3.
Run `pulumi destroy` after each demo session.
