# AWS

The Terraform harness under `harness/terraform/aws` stands up a PicoMQ cluster on ECS Fargate.

## What it creates

| Piece | Role |
| --- | --- |
| VPC (optional) | Greenfield network with public and private subnets, NAT, and an optional S3 gateway endpoint. Or pass an existing VPC and at least two private subnets. |
| RDS Postgres | Shared metadata database. |
| S3 | Shared object store. Tasks use a task role, not static keys. |
| ECS Fargate | One service and task definition per node. |
| Internal ALB | Host-based routing to each node on protocol port `4437`. Health checks hit `/ready` on admin port `9090`. |
| Internal NLB | The Kafka listener. One hostname, `kafka.<domain>`, with a TCP listener port per node (`9092` for node 1, `9093` for node 2, and so on). |
| Private Route53 | Records under `domain` (default `picomq.internal`) that clients and redirects use. |
| Secrets Manager | Bootstrap token for `--auth required`. |

- `node_count = 1` uses `--routing local` and a single hostname (`domain`)
- `node_count >= 2` uses `--routing redirect` and per-node hosts `pico-N.<domain>`

Both load balancers are internal. Reach them from inside the VPC (bastion, VPN, SSM, or another workload). There is no public listener in this harness.

## Kafka

Every node runs the Kafka listener next to the HTTP one. Kafka is TCP with no Host header, so the ALB cannot route it: instead node N advertises `kafka.<domain>:<9092 + N - 1>` and the NLB forwards that port to that node. Clients bootstrap at `kafka.<domain>:9092` and follow the `Metadata` response to whichever node owns a topic.

The tasks run with `PICO_AUTH=required`, so Kafka clients authenticate over SASL PLAIN with the same tokens HTTP takes as bearers, see [Kafka protocol](/docs/kafka#authentication). The harness does not turn on [TLS](/docs/operations/tls), so the exchange is not encrypted, which is why the listener stays inside the VPC and nothing in this harness is public.

From inside the VPC, with `$TOKEN` holding the bootstrap token, whose id is `aws/root`, or a token issued with the `kafka` audience and its own id:

```bash
SASL=(-X security.protocol=SASL_PLAINTEXT -X sasl.mechanisms=PLAIN
      -X sasl.username=aws/root -X sasl.password="$TOKEN")
kcat -b kafka.picomq.internal:9092 "${SASL[@]}" -L        # brokers and topics
kcat -b kafka.picomq.internal:9092 "${SASL[@]}" -t orders -P
```

## Prerequisites

- Terraform `>= 1.15.8`
- AWS credentials that can create the resources above (VPC/EC2, ECS, ELB, RDS, S3, IAM, Route53, Secrets Manager, CloudWatch Logs)
- An amd64 container image (default `ghcr.io/picomq/picomq:latest`)

## Configure and apply

From the repo:

```bash
cd harness/terraform/aws
cp terraform.tfvars.example terraform.tfvars
```

For a greenfield account, omit `vpc_id` and `private_subnet_ids`. Set at least a region, project name, node count, domain, image, and `db_password` (prefer alphanumeric so the Postgres URL stays simple):

```hcl
region     = "us-east-1"
project    = "picomq"
node_count = 2
domain     = "picomq.internal"
image      = "ghcr.io/picomq/picomq:latest"

db_password = "change-me"

force_destroy      = true
create_s3_endpoint = true
db_multi_az        = false
```

Leave `bootstrap_token` unset to generate one and store it in Secrets Manager. Set it only if you already have a token in the form documented under [Authentication](/docs/operations/auth).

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

```bash
terraform output
```

Useful outputs:

- `endpoints`: protocol URLs such as `http://pico-1.picomq.internal`
- `kafka_bootstrap`: `kafka.picomq.internal:9092`, and `kafka_brokers` for the per-node advertised addresses
- `bootstrap_secret_arn`: Secrets Manager ARN for the bootstrap token
- `alb_dns_name`, `kafka_nlb_dns_name`, `vpc_id`, `bucket`, `meta_endpoint`: for wiring clients and debugging

Fetch the bootstrap token (value is the secret string):

```bash
aws secretsmanager get-secret-value \
  --secret-id "$(terraform output -raw bootstrap_secret_arn)" \
  --query SecretString --output text
```

From a host that resolves the private zone and can reach the ALB:

```bash
curl -H "Authorization: Bearer <bootstrap-token>" \
  http://pico-1.picomq.internal/
```

The admin API and console listen on `9090` on the tasks. They are not published on either load balancer. Reach them with a tunnel, sidecar, or security-group path into the task ENIs.

## Deploys

Each node is its own ECS service with one task. A service deploys with a minimum healthy percent of `0` and a maximum of `100`, so the old task stops before the new one starts and two tasks never share a node id.

| Step of a deploy | What happens |
| --- | --- |
| ECS takes the old task out of both load balancers | Clients can no longer reach the node, and it still holds its shards. Requests for its streams are refused until the next step is over |
| ECS sends `SIGTERM` | The node fails readiness for `5` seconds (`--shutdown-drain-sec` in the task definition), hands its shards off, and exits, see [Clean stop](/docs/design/nodes#clean-stop) |
| The new task starts | It registers under the same node id, and joins once both load balancers route to it, see [Joining](/docs/design/nodes#joining) |

- **Drain first.** To redeploy a node with no request refused, move its shards away before ECS touches it. Set its slots to `0`, wait until it serves no shard, and then deploy the service.
- **Slots come back.** The new task registers with the slots it is configured with, and the [balancer](/docs/design/transfers#balancing) hands it its share again.
- **One node at a time.** Wait for the node to show as `active` with its shards before the next one.

```bash
pico admin set-slots 3 --slots 0
pico admin nodes          # until node 3 has no shards
aws ecs update-service --cluster picomq --service picomq-3 --force-new-deployment
```

The admin commands need a path to a task's admin port, see [After apply](#after-apply).

## Existing VPC

Set both `vpc_id` and at least two `private_subnet_ids`. Those subnets need a path to the internet for image pulls (NAT or equivalent) unless you mirror the image privately. Set `create_s3_endpoint = true` if you want a gateway endpoint attached to the private route tables.

## Teardown

```bash
terraform destroy
```

With `force_destroy = true`, the S3 bucket can be deleted even when it still has objects. NAT Gateway and RDS are the main cost drivers while the stack is up.
