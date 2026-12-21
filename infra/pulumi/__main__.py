"""EKS cluster + S3 bucket for Flink state + IRSA roles.

Outputs feed the GitOps layer (Flux postBuild substitution):
  state_bucket        -> ${FLINK_STATE_BUCKET}
  flink_irsa_role_arn -> ${FLINK_IRSA_ROLE_ARN}
"""

import json

import pulumi
import pulumi_aws as aws
import pulumi_awsx as awsx
import pulumi_eks as eks

cfg = pulumi.Config()
name = f"{pulumi.get_project()}-{pulumi.get_stack()}"
k8s_version = cfg.get("k8sVersion") or "1.32"
instance_type = cfg.get("nodeInstanceType") or "m6i.large"
desired = cfg.get_int("nodeDesiredCount") or 3
flink_ns = cfg.get("flinkNamespace") or "flink"
flink_sa = cfg.get("flinkServiceAccount") or "flink"

tags = {"project": pulumi.get_project(), "stack": pulumi.get_stack(), "managed-by": "pulumi"}

# --- Network ---------------------------------------------------------------
vpc = awsx.ec2.Vpc(
    f"{name}-vpc",
    cidr_block=cfg.get("vpcCidr") or "10.42.0.0/16",  # RFC 1918, private only
    number_of_availability_zones=3,
    # dev: Single (cheap); prod: OnePerAz (an AZ outage must not cut egress).
    nat_gateways=awsx.ec2.NatGatewayConfigurationArgs(
        strategy=awsx.ec2.NatGatewayStrategy(cfg.get("natStrategy") or "Single")
    ),
    tags=tags,
)

# --- EKS -------------------------------------------------------------------
node_role = aws.iam.Role(
    f"{name}-node",
    assume_role_policy=json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {"Effect": "Allow", "Principal": {"Service": "ec2.amazonaws.com"}, "Action": "sts:AssumeRole"}
            ],
        }
    ),
    tags=tags,
)
for i, policy in enumerate(
    [
        "arn:aws:iam::aws:policy/AmazonEKSWorkerNodePolicy",
        "arn:aws:iam::aws:policy/AmazonEKS_CNI_Policy",
        "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly",
    ]
):
    aws.iam.RolePolicyAttachment(f"{name}-node-{i}", role=node_role.name, policy_arn=policy)

cluster = eks.Cluster(
    name,
    version=k8s_version,
    vpc_id=vpc.vpc_id,
    public_subnet_ids=vpc.public_subnet_ids,
    private_subnet_ids=vpc.private_subnet_ids,
    node_associate_public_ip_address=False,
    skip_default_node_group=True,
    instance_roles=[node_role],
    create_oidc_provider=True,
    tags=tags,
)

node_group = eks.ManagedNodeGroup(
    f"{name}-ng",
    cluster=cluster,
    node_role=node_role,
    subnet_ids=vpc.private_subnet_ids,
    instance_types=[instance_type],
    scaling_config=aws.eks.NodeGroupScalingConfigArgs(
        min_size=desired, desired_size=desired, max_size=desired + 2
    ),
    labels={"workload": "general"},
)

oidc_arn = cluster.oidc_provider_arn
oidc_issuer = cluster.oidc_provider_url.apply(lambda u: u.replace("https://", ""))


def irsa_trust(namespace: str, sa: str) -> pulumi.Output[str]:
    return pulumi.Output.all(oidc_arn, oidc_issuer).apply(
        lambda a: json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Principal": {"Federated": a[0]},
                        "Action": "sts:AssumeRoleWithWebIdentity",
                        "Condition": {
                            "StringEquals": {
                                f"{a[1]}:sub": f"system:serviceaccount:{namespace}:{sa}",
                                f"{a[1]}:aud": "sts.amazonaws.com",
                            }
                        },
                    }
                ],
            }
        )
    )


# EBS CSI driver: required for Strimzi persistent volumes.
ebs_role = aws.iam.Role(
    f"{name}-ebs-csi", assume_role_policy=irsa_trust("kube-system", "ebs-csi-controller-sa"), tags=tags
)
aws.iam.RolePolicyAttachment(
    f"{name}-ebs-csi",
    role=ebs_role.name,
    policy_arn="arn:aws:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy",
)
aws.eks.Addon(
    f"{name}-ebs-csi",
    cluster_name=cluster.eks_cluster.name,
    addon_name="aws-ebs-csi-driver",
    service_account_role_arn=ebs_role.arn,
    opts=pulumi.ResourceOptions(depends_on=[node_group]),
)

# --- S3: checkpoints / savepoints / HA metadata ----------------------------
bucket = aws.s3.BucketV2(f"{name}-flink-state", force_destroy=False, tags=tags)
aws.s3.BucketVersioningV2(
    f"{name}-flink-state",
    bucket=bucket.id,
    versioning_configuration={"status": "Enabled"},
)
aws.s3.BucketServerSideEncryptionConfigurationV2(
    f"{name}-flink-state",
    bucket=bucket.id,
    rules=[{"apply_server_side_encryption_by_default": {"sse_algorithm": "aws:kms"}, "bucket_key_enabled": True}],
)
aws.s3.BucketPublicAccessBlock(
    f"{name}-flink-state",
    bucket=bucket.id,
    block_public_acls=True,
    block_public_policy=True,
    ignore_public_acls=True,
    restrict_public_buckets=True,
)
# NB: never expire *current* objects by age — incremental RocksDB checkpoints
# share files across checkpoints; Flink owns their retention.
aws.s3.BucketLifecycleConfigurationV2(
    f"{name}-flink-state",
    bucket=bucket.id,
    rules=[
        {
            "id": "noncurrent-and-multipart-cleanup",
            "status": "Enabled",
            "filter": {},
            "noncurrent_version_expiration": {"noncurrent_days": 7},
            "abort_incomplete_multipart_upload": {"days_after_initiation": 1},
        }
    ],
)

# --- IRSA: Flink pods -> S3 ------------------------------------------------
flink_role = aws.iam.Role(f"{name}-flink", assume_role_policy=irsa_trust(flink_ns, flink_sa), tags=tags)
aws.iam.RolePolicy(
    f"{name}-flink-s3",
    role=flink_role.id,
    policy=bucket.arn.apply(
        lambda arn: json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"], "Resource": arn},
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
                        "Resource": f"{arn}/*",
                    },
                ],
            }
        )
    ),
)

pulumi.export("cluster_name", cluster.eks_cluster.name)
pulumi.export("kubeconfig", pulumi.Output.secret(cluster.kubeconfig_json))
pulumi.export("state_bucket", bucket.bucket)
pulumi.export("flink_irsa_role_arn", flink_role.arn)
pulumi.export("region", aws.get_region().name)
