# Cloud stacks

Infrastructure as code and run scripts for moving the pipeline off the local Docker Compose stack (`local/`). Each platform has its own folder, its own Terraform state and its own credentials, and is applied on its own.

| Folder | Purpose |
|---|---|
| [`databricks/`](databricks/README.md) | Lakehouse/batch variant on Databricks Free Edition: Terraform for the schema and volumes, notebooks for keyframes, Whisper and Florence, a local script to upload videos. |
| [`aws/`](aws/README.md) | Scaling variant on AWS (`ap-southeast-1`): a persistent Terraform stack (S3, ECR, network, instance role, budget) and, next, an ephemeral stack for the GPU instances of one run. |

## Why two platforms

- **Databricks (first):** validates the pipeline logic on managed cloud compute and gives baseline numbers: about 62 s of stage time per minute of video, with a GPU for audio and vision ([benchmark](../docs/benchmark-local-vs-databricks.md)). Free Edition is quota-limited and serverless-only, so it cannot show scaling. Pros, cons and usage are in [`databricks/README.md`](databricks/README.md).
- **AWS (later, paused for now):** where scaling is tried with a configuration we choose: workers consuming a backlog, autoscaling on video length, heavier models on larger GPUs, and a URL that starts processing as an event. The plan is [below](#aws-plan).

## AWS plan

The details, rationale and alternatives are in [`aws/README.md`](aws/README.md). In short:

- **Region**: `ap-southeast-1` (Singapore). Hong Kong is opt-in and has less GPU capacity.
- **Two Terraform stacks**: a *persistent* stack that costs almost nothing while idle (S3, ECR, VPC without NAT, instance role, budget alerts) and an *ephemeral* stack (the instances of one run) applied and destroyed per batch, with an auto-terminate safeguard.
- **Kafka and Postgres in Docker on the instance**, from the local compose file, not MSK or RDS, which bill every hour.
- **Storage**: S3 replaces RustFS. With `S3_ENDPOINT` empty, `vidpipe.storage` uses the instance role, so no AWS keys are kept in env files.
- **Compute**: g4dn.xlarge (Deep Learning AMI) first as one box, then a CPU core instance plus GPU workers that autoscale on Kafka consumer lag.
- **Access**: SSM Session Manager instead of open SSH ports.
- **Prerequisite**: enough G and VT vCPU quota in the region (check it first; request an increase only if it is too low).

The mapping from local services to cloud services is in [`docs/architecture.md`](../docs/architecture.md#local-to-cloud-mapping).

## How credentials work

One entry point for every platform: **`source clouds/use.sh <platform>`**, run from the repo root.

- Each platform keeps its credentials in its own folder, `clouds/<platform>/<platform>.env`, created from the committed `<platform>.env.example` next to it. These files are gitignored.
- `use.sh` loads the chosen file into your current shell. Terraform and the helper scripts read the credentials from the environment, so nothing is passed on the command line.
- Switching platforms unsets the previous platform's variables first, so two sets of credentials are never loaded together. A mistyped name changes nothing.

```bash
cp clouds/databricks/databricks.env.example clouds/databricks/databricks.env   # once, then fill it in
source clouds/use.sh databricks                                                 # in every new shell
source clouds/use.sh --clear                                                    # unload
```

`use.sh` is for bash and must be sourced (not executed), in the same terminal where you then run Terraform or a script.

## Getting started

1. **Create and fill the platform's env file** (above). You need the platform's account first: for Databricks, a Free Edition workspace, a catalog and an access token.
2. **Load it** with `source clouds/use.sh <platform>`.
3. **Continue in the platform's README.** The steps below are the same on every platform; the README has the commands.

| Step | Purpose | Where |
|---|---|---|
| Test the connection | Separates network and token problems from Terraform problems before anything is created. | Platform README, "Step 1" |
| Terraform plan and apply | Creates the workspace objects the pipeline needs (schema, storage volumes) and can remove them again with `destroy`. | Platform README, "Step 2" |
| Get a video into storage | Puts the input in the cloud storage. Downloading happens on your machine because cloud IPs are often blocked by video sites. | Platform README, "Step 3" |
| Run the pipeline | Runs the processing code (keyframes, transcription, descriptions) on the platform's compute. | Platform README, "Step 4" |

Start here: **[`databricks/README.md`](databricks/README.md)**. It also has the folder layout and what each folder is for.

## Requirements

- Terraform >= 1.5 (`terraform -version`).
- Internet access from the machine running it, to the platform's API and to the Terraform registry.
- Python and `pip` for the helper scripts. Each platform lists its own packages in its own `requirements.txt`.

Never commit credentials. `clouds/.gitignore` excludes `*.env` (but keeps `*.env.example`), `*.tfvars`, Terraform state and `.terraform/`.

## Status and next steps

| Platform | Status | Next |
|---|---|---|
| Databricks | Terraform, upload script and notebooks 01 to 06 (keyframes, Whisper, Florence-2, OCR, chunks, transcript JSON, embeddings, search) written and run to the end on Free Edition. The job (`jobs.tf`) and the marts notebook (08) are written but not run yet; the summary stage is not ported | Apply and run the job. The comparison with the local run is in [the benchmark](../docs/benchmark-local-vs-databricks.md) |
| AWS | Paused. Persistent stack written (not applied yet) | When resumed: GPU quota check, apply the persistent stack, then the ephemeral GPU stack |
