# AWS

The Terraform harness under `harness/terraform/aws` stands up a PicoMQ cluster with nodes on ECS Fargate or EC2, metadata in Postgres, and data in S3.

## What it creates

| Piece | Role |
| --- | --- |
| VPC (optional) | A new network with private subnets in two zones, a NAT gateway, and an S3 gateway endpoint. Or an existing VPC and at least two private subnets |
| Postgres | An RDS instance for the metadata log, or an existing database through `postgres_url` |
| S3 | The data bucket, or an existing one through `bucket`. Nodes use their role, not static keys |
| Nodes | One ECS service per node on Fargate, or one instance per node on EC2 |
| WAL volumes | With `wal = "disk"`, one EBS volume per node, in that node's zone |
| Internal ALB | HTTP on port `80`, routed by host to each node's protocol port `4437`. Health checks hit `/ready` on admin port `9090` |
| Internal NLB | The Kafka listener, one hostname with a port per node |
| Private Route 53 | `pico-N.<domain>` for clients and redirects, `pico-N.admin.<domain>` for each node's admin listener |
| Secrets Manager | The bootstrap token, and the URL of a created Postgres |
| ECR (optional) | A repository named after the project, with `create_repository` |
| Client (optional) | An instance in the VPC with `pico` set up, with `create_client` |

- `node_count = 1` uses `--routing local` and a single hostname, `domain`.
- `node_count >= 2` uses `--routing redirect` and per-node hosts.
- Both load balancers and the admin listeners are internal. They accept the VPC and the networks in `allowed_cidrs`, and nothing is public.

## Launch types

| | Fargate | EC2 |
| --- | --- | --- |
| A node is | An ECS task of `task_cpu` and `task_memory` on `cpu_architecture` | An instance of `instance_type`, whose type sets the architecture |
| WAL | Object | Object, or a [disk WAL](/docs/design/wal#disk-wal) on the node's volume |
| Admin name | A Cloud Map record | A Route 53 record |
| A new image or `settings` | Replaces each task, stopping the old one first | Replaces every instance together |

With a disk WAL, a volume outlives its instance, so a replaced instance starts on the same disk and replays it. A node whose instance is gone for good is [released](/docs/design/failover#release).

## Kafka

Every node runs the Kafka listener next to the HTTP one. Kafka is TCP with no Host header, so the ALB cannot route it: instead node N advertises `kafka.<domain>:<9092 + N - 1>` and the NLB forwards that port to that node. Clients bootstrap at `kafka.<domain>:9092` and follow the `Metadata` response to whichever node owns a topic.

Nodes run with `PICO_AUTH=required`, so Kafka clients authenticate over SASL PLAIN with the same tokens HTTP takes as bearers, see [Kafka protocol](/docs/kafka#authentication). The harness does not turn on [TLS](/docs/operations/tls), so the exchange is not encrypted, which is why the listener stays inside the VPC.

From inside the VPC, with `$TOKEN` holding the bootstrap token, whose id is `aws/root`, or a token issued with the `kafka` audience and its own id:

```bash
SASL=(-X security.protocol=SASL_PLAINTEXT -X sasl.mechanisms=PLAIN
      -X sasl.username=aws/root -X sasl.password="$TOKEN")
kcat -b kafka.picomq.internal:9092 "${SASL[@]}" -L        # brokers and topics
kcat -b kafka.picomq.internal:9092 "${SASL[@]}" -t orders -P
```

## Prerequisites

- Terraform `>= 1.15.8`
- AWS credentials that can create the resources above: VPC and EC2, ECS, ELB, RDS, S3, IAM, Route 53, Cloud Map, Secrets Manager, ECR, CloudWatch Logs
- A container image, `ghcr.io/picomq/picomq:latest` by default, for `linux/amd64` or `linux/arm64`

## Configure and apply

```bash
cd harness/terraform/aws
cp terraform.tfvars.example terraform.tfvars
```

The example file lists every variable with a comment. A three node cluster with a disk WAL:

```hcl
region     = "us-east-1"
project    = "picomq"
node_count = 3

launch_type = "EC2"
wal         = "disk"

create_client = true
```

| Variable | Default | Effect |
| --- | --- | --- |
| `node_count` | `1` | Nodes in the cluster |
| `launch_type` | `FARGATE` | `FARGATE` or `EC2` |
| `cpu_architecture`, `task_cpu`, `task_memory` | `X86_64`, `512`, `1024` | The Fargate task |
| `instance_type` | `m7i.large` | The EC2 instance |
| `wal` | `object` | `object`, or `disk` on EC2 |
| `wal_volume_type`, `wal_volume_size`, `wal_volume_iops` | `gp3`, `20` GiB, `3000` | The disk WAL volume. `io2` answers a write in about half the time of `gp3` and costs more |
| `region`, `project`, `domain` | `us-east-1`, `picomq`, `picomq.internal` | Where the cluster runs, the prefix of its resource names, and its private zone |
| `image` | `ghcr.io/picomq/picomq:latest` | The image every node and the client run |
| `create_repository` | `false` | Creates an ECR repository to push builds to |
| `vpc_id`, `private_subnet_ids`, `create_s3_endpoint` | none, none, `false` | An existing network, see [Existing VPC](#existing-vpc) |
| `allowed_cidrs` | `[]` | Networks besides the VPC that reach the HTTP, admin, and Kafka ports |
| `postgres_url` | none | An existing Postgres instead of RDS |
| `postgres_instance_class`, `postgres_multi_az` | `db.t4g.micro`, `true` | The created RDS instance |
| `bucket` | none | An existing bucket instead of a new one |
| `bootstrap_token` | generated | A token in the form in [Authentication](/docs/operations/auth) |
| `settings` | `{}` | Extra `PICO_*` settings for every node, such as `PICO_NODE_TIMEOUT_SEC` |
| `create_client`, `client_instance_type` | `false`, `t3.small` | The client instance |
| `force_destroy` | `false` | Lets destroy remove the bucket contents, repository images, secrets, and the database without a final snapshot |

Initialize with either local state or an S3 backend:

```bash
# Local state (fine for a quick personal bring-up. Keep terraform.tfstate until destroy)
terraform init -backend=false

# Or S3 state (recommended if you want destroy to work from another process).
# Create a dedicated bucket first, separate from the PicoMQ data bucket.
cp backend.hcl.example backend.hcl
# edit bucket / region / key

terraform init -backend-config=backend.hcl
```

If you already applied with local state and want to move it, use `terraform init -backend-config=backend.hcl -migrate-state`.

```bash
terraform plan
terraform apply
```

## After apply

| Output | Holds |
| --- | --- |
| `endpoints` | Protocol URLs such as `http://pico-1.picomq.internal` |
| `admin_endpoints` | Admin and console URLs such as `http://pico-1.admin.picomq.internal:9090` |
| `kafka_bootstrap`, `kafka_brokers` | `kafka.picomq.internal:9092`, and each node's advertised address |
| `bootstrap_secret_arn` | The Secrets Manager ARN of the bootstrap token |
| `client_instance_id` | The client instance, for Session Manager |
| `node_instance_ids`, `wal_volume_ids`, `zones` | Each node's instance, WAL volume, and zone on EC2 |
| `http_dns_name`, `kafka_dns_name` | The load balancers |
| `vpc_id`, `private_subnet_ids`, `node_security_group` | The network, for wiring other workloads |
| `bucket`, `postgres_address`, `repository_url`, `log_group` | Storage, the image repository, and node logs |

On the client, `pico` already points at node 1 and its admin listener, with the bootstrap token:

```bash
aws ssm start-session --target "$(terraform output -raw client_instance_id)"
pico admin nodes
pico create /orders --content-type text/plain
echo hello | pico append /orders
```

Elsewhere in the VPC, fetch the bootstrap token from Secrets Manager:

```bash
aws secretsmanager get-secret-value \
  --secret-id "$(terraform output -raw bootstrap_secret_arn)" \
  --query SecretString --output text
```

## Deploys

- **Fargate.** Each node is its own ECS service with one task, deployed with a minimum healthy percent of `0` and a maximum of `100`, so a deploy stops the old task before starting the new one and two tasks never share a node id. ECS stops a task with `SIGTERM` and waits `30` seconds by default, more than the `5` second drain, so the node hands its streams off before it exits.
- **EC2.** A new image or `settings` replaces every instance in one apply, so all nodes restart together. A disk WAL volume is detached from the old instance and attached to the new one.

What clients see during a restart is in [Docker](/docs/operations/deployment/docker#restarts-and-upgrades).

## Existing VPC

Set both `vpc_id` and at least two `private_subnet_ids`. Those subnets need a path to the internet for image pulls, NAT or equivalent, unless you mirror the image privately. Set `create_s3_endpoint = true` for a gateway endpoint on the subnets' route tables.

## Teardown

```bash
terraform destroy
```

The NAT gateway and RDS are the main cost drivers while the stack is up.
