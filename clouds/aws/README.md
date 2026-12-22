# AWS stack

Terraform for the AWS variant of the pipeline: the place where scaling is tried with a configuration we choose (several workers on a backlog, autoscaling, larger GPUs, an upload that starts processing as an event). Databricks stays the lakehouse variant and the source of the baseline numbers; see [`../README.md`](../README.md#why-two-platforms).

Region: **`ap-southeast-1` (Singapore)**, a variable. Hong Kong (`ap-east-1`) was considered: it is an opt-in region with fewer instance types and less GPU Spot capacity, and is usually dearer.

**Not deployed.** The persistent stack exists as Terraform that has not been applied; the ephemeral stack is a design.

## Design: two stacks

| Stack | What | Lifetime | Cost while idle |
|---|---|---|---|
| `terraform/persistent/` | S3 bucket, ECR repositories for the 4 images, VPC with public subnets and a free S3 gateway endpoint, a security group with no inbound ports, the instance role (S3 for this bucket only, ECR pull, SSM, CloudWatch), an optional monthly budget with email alerts | Applied once, kept | A few cents (S3 and ECR storage) |
| `terraform/ephemeral/` (design only) | The instances of one run: a g4dn.xlarge with the compose stack, later a CPU core instance plus a GPU Auto Scaling group | Applied per batch, destroyed after; auto-terminate as a safeguard | Nothing once destroyed |

### Current approach and rationale

- **Kafka and Postgres run in Docker on the ephemeral instance**, from the same `local/infra/docker-compose.yml`, not on MSK or RDS. MSK, RDS and NAT gateways bill every hour whether a run happens or not; here they would cost more than the GPU time.
- **No NAT gateway.** Instances sit in public subnets so they can reach ECR, SSM and Hugging Face, and the security group has no inbound rules from outside, so nothing can connect to them. Access is SSM Session Manager.
- **No AWS keys in env files.** On AWS the workers set `S3_ENDPOINT` to an empty string, and `vidpipe.storage` then uses boto3's default credentials (the instance role). On your machine Terraform uses `AWS_PROFILE`.
- **Local Terraform state**, like the Databricks stack: one operator on one machine, and an S3 backend would need a bucket created before this stack. The ephemeral stack will read this stack's outputs from that local state.

### Limitations

- Kafka and Postgres die with the ephemeral instance, so results must be exported (or the database dumped to S3) before `destroy`.
- Single broker, replication factor 1, as locally.
- Local state is lost if the machine is; the resources then have to be imported or removed by hand.

### Alternatives (documented, not used)

| Alternative | When it would be worth it |
|---|---|
| MSK (or MSK Serverless) | Several producers and consumers running all the time, or a need for managed replication |
| RDS Postgres + pgvector | Results that must outlive runs and be queried by other services |
| NAT gateway + private subnets | Compliance needs that forbid public IPs on instances |
| EKS / ECS | Many services to schedule; one or two instance types do not need it |
| S3 backend for state | More than one person or machine running Terraform |

## Requirements

- An AWS account (an existing one is fine; everything this project creates is prefixed `vidpipe` and tagged `Project=vidpipe`), and an IAM Identity Center (SSO) user or an IAM user for daily work, not the root user.
- **Enough GPU quota** in `ap-southeast-1`: *Running On-Demand G and VT instances* (and *All G and VT Spot Instance Requests* for Spot), counted in vCPUs. A g4dn.xlarge needs 4; 8 allows two. Check the current values (below) and request an increase in Service Quotas only if they are too low; approval can take days.
- Terraform >= 1.5 and the AWS CLI v2.
- Run AWS commands from your own machine, not the company VM.

## Setup

```bash
aws configure sso --profile vidpipe      # or: aws configure --profile vidpipe (access keys)
cp clouds/aws/aws.env.example clouds/aws/aws.env    # then fill in TF_VAR_alert_email
source clouds/use.sh aws                            # from the repo root
```

| Variable | Required | Meaning |
|---|---|---|
| `AWS_PROFILE` | yes | Profile from `~/.aws/config` |
| `AWS_REGION` | yes | `ap-southeast-1` |
| `TF_VAR_region` | no | Defaults to `ap-southeast-1` |
| `TF_VAR_alert_email` | no | Budget alert address; empty creates no budget |
| `TF_VAR_monthly_budget_usd` | no | Defaults to 20 |
| `TF_VAR_budget_project_only` | no | `false` (default): the budget counts the whole account. `true`: only `Project=vidpipe`, after the `Project` cost allocation tag is activated in Billing > Cost allocation tags |

## Step 1: test the connection

```bash
aws sts get-caller-identity      # prints the account and user; an error means a profile or login problem

# GPU quota in vCPUs (On-Demand and Spot G and VT); 0 means a request is needed
aws service-quotas list-service-quotas --service-code ec2 \
  --query "Quotas[?contains(QuotaName, 'G and VT')].[QuotaName,Value]" --output table

# Names this stack will use, to rule out a clash with what the account already has
aws iam get-role --role-name vidpipe-worker 2>&1 | head -1
aws ecr describe-repositories --query "repositories[?starts_with(repositoryName, 'vidpipe/')].repositoryName"
```

## Step 2: plan and apply the persistent stack

```bash
cd clouds/aws/terraform/persistent
terraform init
terraform plan
terraform apply
terraform output
```

The budget sends a confirmation email that has to be accepted once. `terraform destroy` refuses to delete a non-empty bucket or ECR repository unless `TF_VAR_force_destroy=true`.

## Rollout

The design is meant to be built in steps, each usable on its own:

1. **Persistent stack**, after checking the GPU quota.
2. **One instance**: a g4dn.xlarge with the compose stack, S3 instead of RustFS, Ollama on the host, and auto-terminate.
3. **Split**: a CPU core instance plus a GPU Auto Scaling group that follows the Kafka consumer lag of `frame.extracted`, with at most 6 workers (one per partition).
4. **Event-driven**: an upload to S3 triggers a Lambda that sends `video.requested`.
