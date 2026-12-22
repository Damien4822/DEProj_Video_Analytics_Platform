# Databricks stack

Terraform, notebooks and a helper script for the Databricks (lakehouse/batch) variant of the pipeline. It targets **Databricks Free Edition**: serverless compute only (no custom clusters; GPU is an optional serverless choice), one workspace, no account-level API, and outbound internet limited to a list of trusted domains.

## Purpose, usage, pros and cons

**Aim.** Databricks is the first cloud target, used to prove the pipeline on a real lakehouse before investing in scaling infrastructure. The question it answers is: does the extraction logic (keyframes, Whisper, Florence-2, OCR) work on managed cloud compute, with data in Unity Catalog volumes and Delta tables, and how much compute does a minute of video cost? It is a validation stage, not the scaling stage.

**What it is used for here**
- Terraform for the schema and volumes, applied and destroyed from a local machine.
- Notebooks 01 to 06 running the same `src/vidpipe` code as the Kafka workers, one named video at a time, from keyframes to embeddings and semantic search. All six have run to the end on Free Edition.
- Delta tables for the results, and a local helper script that uploads videos and avoids duplicates.
- Timings per minute of video (printed by notebook 02) as input for the scaling design.

| Pros | Cons |
|---|---|
| Free to start; no servers to manage. | Serverless only: no custom clusters, no choice of instance, a single small GPU option. |
| Unity Catalog volumes and Delta tables map directly onto the object store and Postgres of the local stack. | Compute and GPU quotas: when exceeded, compute goes offline until the quota resets, so long videos and model comparisons are rationed. |
| Git folders and source-format notebooks keep the code in this repo. | Package versions on the serverless images drift; notebook 02 needed pins (`av`, cuBLAS 12) to run. |
| Terraform provider works from outside the workspace. | Outbound internet is limited, and video sites may challenge cloud IPs, so downloads happen on a local machine. |
| | Nothing here is event-driven: a notebook is started by hand per video, so there is no queue, partitioning or autoscaling to measure. |

**Why move on to AWS.** The goal of the cloud work is to show scaling: several workers consuming a backlog, autoscaling on video length, heavier models on larger GPUs, and a URL submitted to start processing as an event. Free Edition cannot show that, because its limits are quotas and a fixed single GPU, not configuration choices. AWS lets the same pipeline run with a configuration we choose and pay for only while it runs (see the [AWS plan](../README.md#aws-plan)). Databricks stays as the lakehouse variant and the source of the baseline numbers.

Division of labour: **Terraform declares the objects** (schema, volumes; later a job), **notebooks hold the processing code** and run on Databricks compute, and **local scripts** do what must happen on your own machine.

## Folder layout

```
clouds/databricks/
├── README.md                  this file
├── databricks.env.example     template for the credentials (copy to databricks.env, gitignored)
├── requirements.txt           Python packages for the scripts in scripts/ (not for the notebooks)
├── terraform/                 infrastructure as code, run from your machine
│   ├── versions.tf            Terraform and provider version pins
│   ├── provider.tf            empty provider block; host and token come from the environment
│   ├── variables.tf           inputs: catalog_name (required), schema_name, workspace_name, volumes
│   ├── main.tf                the schema and the volumes
│   ├── jobs.tf                the notebooks in order as one serverless job (only when repo_path is set)
│   └── outputs.tf             the schema name and the /Volumes/... paths for notebooks
├── notebooks/                 processing code, run on Databricks (pulled in through a Git folder)
│   ├── 00_smoke_test.py       checks what the compute allows: packages, CPU/RAM, repo import, network
│   ├── 01_extract_keyframes.py  keyframes from the videos in `raw` -> `videos` and `frames` tables
│   ├── 02_transcribe_and_describe.py  Whisper + Florence-2 + OCR -> audio, visual, object and OCR tables (resumable)
│   ├── 03_build_chunks.py     overlapping time windows of speech, scene and on-screen text -> `chunks` table
│   ├── 04_build_transcript.py whole-video transcript JSON (for a summarizing LLM) -> `video_timelines` table
│   ├── 05_embed_chunks.py     one vector per chunk (same TextEmbedder as local) -> `chunk_embeddings` table
│   ├── 06_search_chunks.py    semantic search over the stored vectors (read-only)
│   ├── 07_run_timings.py      stage timings of one video from `stage_timings` (read-only)
│   └── 08_build_marts.py      analytics tables: cost per video minute, time per stage, object screen time
└── scripts/                   helpers that run on your own machine
    └── upload_video.py        download a video with yt-dlp, upload it to the `raw` volume, delete the local copy
```

| Folder | What lives there | Where it runs |
|---|---|---|
| `terraform/` | Declarations of what must exist in the workspace. Creating, changing and destroying objects. Never processes data. | Your machine, calling the workspace API |
| `notebooks/` | The pipeline stages, reusing `src/vidpipe` (keyframes, quality checks, `FrameDescriber`). Written as plain `.py` files in Databricks source format so they diff in git. | Databricks serverless compute |
| `scripts/` | Work that cannot run on Databricks, such as downloading from YouTube (cloud IPs are often challenged). | Your machine |

## What Terraform creates

| Resource | Purpose |
|---|---|
| Schema `vidpipe` (in your catalog) | Holds the pipeline's tables and volumes |
| Volumes `raw`, `models`, `frames` | Videos plus the `_sources.json` register of the URLs they came from (written by the upload script), model weights and the Hugging Face cache, keyframe images |

The notebooks create the Delta tables themselves (`videos` includes the `source_url` the video came from): `videos`, `frames`, `audio_segments`, `visual_segments`, `detected_objects`, `ocr_items`, `chunks`, `video_timelines` (the transcript JSON as text, with its SHA-256) and `chunk_embeddings` (vectors as float arrays, keyed by chunk and model) and `stage_timings` (one row per stage and model with its measured start, finish and elapsed seconds; notebooks 01 to 05 write it, 07 shows it).

## Requirements

- A Databricks Free Edition workspace with a **catalog** already created (Terraform creates the schema inside it, not the catalog).
- A **personal access token**: user menu > Settings > Developer > Access tokens > Generate new token. Use a short lifetime and copy it once.
- **Terraform >= 1.5** (`terraform -version`).
- Internet access from your machine to `https://<workspace>.cloud.databricks.com` and to the Terraform registry.
- For the scripts: `pip install -r requirements.txt`, `ffmpeg` on the PATH, and for YouTube links a JavaScript runtime (Deno 2+ or Node 20+) that yt-dlp can find.

## Setup

```bash
cp clouds/databricks/databricks.env.example clouds/databricks/databricks.env    # then fill it in
source clouds/use.sh databricks                                                  # from the repo root
```

| Variable | Required | Meaning |
|---|---|---|
| `DATABRICKS_HOST` | yes | Workspace URL, `https://dbc-xxxx.cloud.databricks.com` |
| `DATABRICKS_TOKEN` | yes | The personal access token |
| `DATABRICKS_WAREHOUSE_ID` | no | Id of a SQL warehouse (the last part of its HTTP path under SQL Warehouses > Connection details). Lets the upload script check the `videos` table for already-processed URLs; without it that check is skipped |
| `TF_VAR_catalog_name` | yes | Name of your existing catalog (see the Catalog view) |
| `TF_VAR_schema_name` | no | Defaults to `vidpipe` |
| `TF_VAR_repo_path` | no | Workspace path of the Git folder with this repo; set it to create the job ([Step 5](#step-5-run-everything-as-a-job)) |
| `TF_VAR_vision_device` | no | Device of notebook 02 in the job, `cpu` by default |
| `TF_VAR_workspace_name` | no | Label used only in the schema comment |

Never commit `databricks.env`, tokens or `*.tfvars`.

## Step 1: test the connection

Do this before Terraform. It separates network and token problems from Terraform problems. Run it in the shell where you sourced the credentials.

```bash
# Is the workspace reachable? Any HTTP response (a 404 is normal) means yes.
curl -sSI -m 15 "$DATABRICKS_HOST" | head -1

# Does the token work? Expect 200; 401 or 403 means a bad or expired token.
curl -s -o /dev/null -w "API status: %{http_code}\n" \
  -H "Authorization: Bearer $DATABRICKS_TOKEN" \
  "${DATABRICKS_HOST%/}/api/2.0/preview/scim/v2/Me"
```

| Result | Meaning and fix |
|---|---|
| `No route to host` or timeout | The workspace is not reachable from this machine. Check `DATABRICKS_HOST` and your internet connection. |
| `API status: 401` or `403` | Token is invalid or expired. Generate a new one. |
| `API status: 200` | Connection and token are fine. Continue. |

## Step 2: plan and apply

```bash
cd clouds/databricks/terraform
terraform init       # downloads the databricks provider
terraform plan       # shows what would be created; changes nothing
terraform apply      # creates the schema and volumes
terraform output     # prints the /Volumes/... paths for notebooks
```

If `plan` reports an authentication error that points to the OAuth page, the provider found no usable token. Check, in order:
1. The credentials are loaded in this shell (`echo "${DATABRICKS_TOKEN:+set}"`), using `source clouds/use.sh databricks`, in the same terminal.
2. Step 1 returned `200` for the token.
3. No `DATABRICKS_CONFIG_PROFILE`, `DATABRICKS_AUTH_TYPE` or `~/.databrickscfg` is overriding the token.
4. The env file has no quotes, trailing spaces or Windows line endings.

`terraform destroy` removes everything Terraform created, including the volumes and the files in them. Terraform state is local (gitignored), so run it from the machine where you applied.

## Step 3: get a video into the `raw` volume

**Optional first: see what is already in `raw`**, so you can reuse a video (and its file name) instead of uploading it again:

```bash
pip install -r clouds/databricks/requirements.txt
python clouds/databricks/scripts/upload_video.py --list      # after `source clouds/use.sh databricks`
```

It prints each file name, its size and the URL it was submitted from. The name is what you later paste into the `filename` widget of notebooks 01 and 02.

**To add a new video:** upload a video (mp4, webm, mkv or mov) by hand in the Catalog view, or use the helper, which downloads on your machine and uploads through the Files API (the local copy is deleted once the remote size matches):

```bash
python clouds/databricks/scripts/upload_video.py "<video url>"      # after `source clouds/use.sh databricks`
```

**How duplicates are avoided.** The `raw` volume holds a small register, `_sources.json`, mapping each submitted URL to its file name (YouTube links are matched by video id, so `youtu.be/...` and `watch?v=...` count as the same video). The helper checks it first, **before contacting the video site at all**. If the URL is registered and its file is still in `raw`, it stops and prints the file name. A video that is in `raw` but not in the register (uploaded by hand or earlier) is recognised by its id and added to the register. After a new upload the URL and file name are recorded. Add `--force` to skip the checks and upload again. When it finishes it prints the `filename` to paste into notebooks 01 and 02. The notebooks ignore `_sources.json`, except that 01 copies the URL from it into the `source_url` column of the `videos` table.

**Checking the table too.** If `DATABRICKS_WAREHOUSE_ID` is set, the helper also asks the `videos` table which URLs were already processed. That catches a video whose file was later deleted from `raw`: the table still knows it was processed, so it is not downloaded again. This uses the SQL warehouse, which may take a minute to start. Without the id the helper prints a note and checks only `raw`. Videos processed before this change have no `source_url` until notebook 01 is re-run on them.

## Step 4: run the notebooks

1. Create a **Git folder** in the workspace that clones this repo, so notebooks can import `src/vidpipe`. After each push, press Pull.
2. Open `notebooks/00_smoke_test`, attach serverless compute, fill in the `catalog` widget and run it.
3. Have the video in `raw` first (Step 3). Run `01_extract_keyframes`, then `02_transcribe_and_describe` (attach serverless **GPU** for 02, or set its `device` widget to `cpu`).
4. **One video at a time:** both notebooks require the `filename` widget (the video's name in `raw`, e.g. `abc123.webm`) and stop if it is empty, so nothing else in `raw` is processed. Notebook 02 is resumable: it skips audio that is already transcribed and frames that are already described, and saves vision results every `write_every` frames, so a quota cut loses at most one batch. After re-running 01 with another `diff_threshold` or `sample_fps`, just run 02 again: it removes the descriptions of frames that are no longer keyframes and describes the new ones.
5. After 02 has finished a video, run `03_build_chunks` and `04_build_transcript` with the same `filename`. They run on plain serverless CPU, install no packages and stop with a message if 02 has not described every keyframe. 03 has `window_s` and `overlap_s` widgets (45 and 10 by default); other values create a separate `chunk_version` beside the old chunks. 04 writes nothing when the rebuilt JSON is identical. If either fails on `import pydantic`, install it with `%pip install pydantic` and restart Python.
   Then `05_embed_chunks` (the default is now `BAAI/bge-m3`, the same as the local pipeline; set `model` to `BAAI/bge-small-en-v1.5` for a quick CPU run, or `device` to `cuda` to speed up bge-m3 at the cost of GPU quota) and `06_search_chunks` (type a question in the `query` widget; keep its `model` equal to 05's). 05 is resumable and re-embeds a chunk only when its text changed; 06 only reads. Last, `07_run_timings` (only the `filename` widget) shows the stage timings, like the Timings table of the local run record.
6. The notebook files begin with a `# /// script` header (`environment_version = "6"`; 00 and 01 also name `base_environment = "databricks_ai_v6"`). Databricks writes it when a notebook is saved from the workspace, and it selects the serverless environment the notebook ran on. Keep it, so a re-run uses the same base environment as the successful run; 02 has none and relies on its own pins.
7. Each notebook installs its own pinned packages in its first `%pip` cell. If a version error appears, fix only the versions and copy the working pins back into the repo. Notebook 02 prints the versions that worked in its last cell. It pins `av` and `nvidia-cublas-cu12` and preloads the cuBLAS 12 library on GPU, because the GPU image ships a newer CUDA than `ctranslate2` (under faster-whisper) expects; `faster-whisper` itself is not pinned yet.

Serverless compute is small, so keep to one video at a time. Notebook 02 prints seconds of compute per minute of video, for the scaling notes.

## Step 5: run everything as a job

`terraform/jobs.tf` defines the job `vidpipe-pipeline`: keyframes, describe, then chunks and transcript side by side, embeddings and marts. **Written but not applied yet**, so read the plan before applying. It needs the Git folder from Step 4.

```bash
export TF_VAR_repo_path="/Workspace/Users/<you>/DEProj_Video_Analytics_Platform"   # or put it in databricks.env
cd clouds/databricks/terraform
terraform validate && terraform plan      # expect one new databricks_job
terraform apply
```

Pull the Git folder first, then start the job from **Jobs & Pipelines > vidpipe-pipeline > Run now with different settings**, with `filename` set to the video's name in `raw`.

The job's compute has no GPU, so notebook 02 runs on `cpu`, which is slow. To use the GPU, run 01 and 02 by hand as in Step 4 and then start the job with the same `filename` and `diff_threshold`: 02 is resumable and skips the finished work.

## Checking the local and Databricks runs against each other

A recorded comparison of both runs on one 48 min lecture is in [`docs/benchmark-local-vs-databricks.md`](../../docs/benchmark-local-vs-databricks.md).

Notebooks 03 to 05 print the same quantities as the local SQL checks in [`local/README.md`](../../local/README.md#check-the-result-in-postgres), so the two runs can be compared side by side: chunks per video, vectors per model with their dimension, and chunks versus embedded (which should be equal). Run both on the same video and the same embedding model. The numbers should be close but not necessarily identical: video ids differ (the local id comes from the URL or file hash, the Databricks one from the file name), and model outputs can differ slightly between machines.

## Free Edition notes

- Terraform works on Free Edition from your own machine (apply and destroy tested). Databricks Asset Bundles run Terraform on Databricks itself, and reports suggest the outbound domain restriction blocks that; not tested here.
- Account-level resources (creating workspaces, users, metastores) are not available.
- Compute and GPU use is quota-limited. When a quota is exceeded the compute goes offline until it resets; data and settings stay.
- Databricks compute IPs may be challenged by YouTube. Use `scripts/upload_video.py` instead of downloading in a notebook.

## Next

Also planned: raw audio in Unity Catalog volumes, and serving embeddings through Databricks Vector Search (endpoints are restricted on Free Edition). If Spark is ever adopted, shared logic such as `FrameDescriber` is written once and used by both the Kafka worker and a Spark `mapInPandas` variant.

1. Apply and run the job, with a higher keyframe threshold, and compare it with the [recorded run](../../docs/benchmark-local-vs-databricks.md).
2. Find out why keyframe extraction is about 7 times slower here than locally.
3. The summary stage is not ported: it needs an LLM server, which Free Edition does not give us.

Heavier models (larger Whisper and Florence-2 variants) and frame batching are left for the AWS stack, where GPU time is not rationed by a quota.
