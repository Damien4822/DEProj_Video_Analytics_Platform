# Cloud stacks

Infrastructure as code and run scripts for moving the pipeline off the local Docker Compose stack (`local/`). Each platform has its own folder, its own Terraform state and its own credentials, and is applied on its own.

| Folder | Purpose |
|---|---|
| [`databricks/`](databricks/README.md) | Lakehouse/batch variant on Databricks Free Edition: Terraform for the schema and volumes, notebooks for keyframes, Whisper and Florence, a local script to upload videos. |
| `aws/` | Reserved for the AWS stacks (persistent and ephemeral). |

## Why two platforms

- **Databricks (first):** validates the pipeline logic on managed cloud compute and gives baseline numbers (compute seconds per minute of video). Free Edition is quota-limited and serverless-only, so it cannot show scaling. Pros, cons and usage are in [`databricks/README.md`](databricks/README.md).
- **AWS (next):** where scaling is tried with a configuration we choose: workers consuming a backlog, autoscaling on video length, heavier models on larger GPUs, and a URL that starts processing as an event. The plan is [below](#aws-plan).

## AWS plan

- **Compute**: an EC2 GPU instance (g4dn.xlarge, Deep Learning AMI) for the vision and Whisper workers. It is started for a batch and terminated after, since a GPU is only worth paying for while it works.
- **Storage**: S3 replaces the local RustFS store. The code already talks the S3 API, so this is an endpoint change.
- **Infrastructure as code**: Terraform with two stacks. A *persistent* stack (S3, networking, IAM, database) and an *ephemeral* stack (the GPU instance) that can be applied and destroyed per run, with an auto-terminate safeguard.
- **Access**: SSM Session Manager instead of open SSH ports.
- **Prerequisite**: a GPU instance vCPU quota increase request.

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
| Databricks | Terraform, upload script and notebooks 01 to 06 (keyframes, Whisper, Florence-2, OCR, chunks, transcript JSON, embeddings, search) written and run to the end on Free Edition. No job yet; the summary stage is not ported | Compare the results with the local run, and add a job |
| AWS | Planned, folder empty | Terraform for the GPU stack and the scaling work, which the quota-limited Free Edition cannot show |
