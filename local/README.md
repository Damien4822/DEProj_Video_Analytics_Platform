# Local stack

How to run the pipeline on a laptop or VM: Kafka, an S3-compatible store and Postgres + pgvector in Docker Compose, with the workers in terminals or in containers. What the stages do and why is in [`docs/architecture.md`](../docs/architecture.md).

## Contents

1. [Folder layout](#folder-layout)
2. [Setup](#setup)
3. [The first run, step by step](#the-first-run-step-by-step)
4. [Models](#models)
5. [Run the workers in terminals](#run-the-workers-in-terminals)
6. [Or run the workers in containers](#or-run-the-workers-in-containers)
7. [Check the result in Postgres](#check-the-result-in-postgres)
8. [Embeddings and semantic search](#embeddings-and-semantic-search)
9. [Verifying a full run](#verifying-a-full-run)
10. [Choose the keyframe threshold](#choose-the-keyframe-threshold)
11. [Analytics views](#analytics-views)
12. [Failures and tests](#failures-and-tests)
13. [Known constraints](#known-constraints)
14. [Status and next steps](#status-and-next-steps)

## Folder layout

```
local/
├── config/pipeline.yaml     # Kafka bootstrap + topic definitions
├── infra/
│   ├── docker-compose.yml   # Kafka (KRaft), Kafka UI, RustFS (S3), Postgres + pgvector, workers
│   └── .env.example
├── Dockerfile               # worker images
├── ca/                      # optional custom CA certificate for image builds (git-ignored)
├── scripts/
│   ├── ingest_video.py      # entry point: download (or take a file), store it, announce video.stored
│   ├── submit_video.py      # optional: publish to video.requested for the downloader worker
│   ├── create_topics.py     # idempotent topic create/update
│   ├── init_storage.py      # idempotent bucket creation
│   ├── apply_sql.py         # apply sql/*.sql to an existing database
│   ├── check_models.py      # check (and optionally download) the models the pipeline needs
│   ├── tune_keyframes.py    # how many keyframes each threshold keeps for a video file
│   ├── run_report.py        # check a finished run, save its stage timings, write a run record
│   └── search.py            # semantic search over the embedded chunks
├── services/                # one folder per worker
│   ├── downloader/  audio_worker/  frame_extractor/
│   ├── vision_worker/  chunk_builder/  timeline_builder/
│   ├── summarizer/
│   └── embedder/            # chunk.ready -> vector in pgvector -> chunk.embedded
├── sql/                     # schema DDL, run on first Postgres start
├── tests/                   # unit tests and DB idempotency tests
├── runs/                    # run records written by run_report.py (created on first use)
├── demo/                    # the notebook experiments
│   ├── Setup.ipynb          # env checks + sample downloads
│   ├── audio/transcript.ipynb
│   ├── image/image_process.ipynb
│   └── video/video_processing.ipynb
├── requirements.txt
└── ssl.env.example          # optional CA bundle paths
```

## Setup

Python 3.10 is recommended. A release-candidate Python 3.11 breaks `transformers`.

```bash
cd local                      # from the repo root
python3.10 -m venv .env
source .env/bin/activate
pip install -r requirements.txt
pip install -e ..          # makes the shared `vidpipe` package importable (the scripts and workers need it)
```

The notebooks under `local/demo/` (start with `Setup.ipynb`) are the original single-machine stage. The Kafka pipeline below does not need them.

### Before you start

| Need | For | Check |
|---|---|---|
| Docker with Compose v2 | the infrastructure (and the containers, if you choose them) | `docker compose version` |
| Python 3.10 and the venv above | `ingest_video.py`, `check_models.py`, and every worker in the terminal route | `python --version` inside the venv |
| `ffmpeg` (with `ffprobe`) on the PATH | `ingest_video.py` (it reads the video's duration and merges streams), and the audio worker in the terminal route (the containers include their own) | `ffmpeg -version` |
| Ollama and `qwen2.5:3b` | the summarizer only; the rest of the pipeline runs without it | `ollama list` |
| About 3 GB for models, plus the Docker images | first-run downloads ([Models](#models)) | |

Two things to know for the first run:
- Use a **short video** (a few minutes) first. The video is fetched by `scripts/ingest_video.py` on your own machine, with your network, so a YouTube link also needs a JavaScript runtime (Deno 2+ or Node 20+) there. There is no downloader container.
- Pick **one route** for the workers: [terminals](#run-the-workers-in-terminals) or [containers](#or-run-the-workers-in-containers). Do not run both at once, and note that they keep separate model caches (your Hugging Face cache versus the `models` volume), so each downloads the models once.

## The first run, step by step

Terminal route (for containers, follow steps 1 and 2 and then [the container section](#or-run-the-workers-in-containers)):

1. Create the venv and install, as above (once).
2. `cd local/infra && cp .env.example .env && docker compose up -d`, then `docker compose ps` until Kafka and Postgres show `healthy`.
3. From `local/`: `python scripts/create_topics.py` and `python scripts/init_storage.py` (both are idempotent; `create_topics.py --dry-run` previews the topics). The Postgres tables are created automatically on a new volume.
4. `python scripts/check_models.py --download`, and `ollama pull qwen2.5:3b` if you want summaries.
5. Start the workers, each in its own terminal ([list](#run-the-workers-in-terminals)).
6. Ingest a video with `python scripts/ingest_video.py "<video url>"` (or `--file path/to/video.mp4`) and watch it go through (the SQL under "Check the result in Postgres"). Start the workers first; messages are kept, so a worker started later still picks them up.

## Models

The pipeline uses these models. All run on the CPU and stay on your machine once downloaded. Sizes are approximate.

| Model | Used by | Setting | Size | Where it lives | How it gets there |
|---|---|---|---|---|---|
| `Systran/faster-whisper-small` | audio worker | `WHISPER_MODEL` | ~490 MB | Hugging Face cache | downloaded on first use |
| `microsoft/Florence-2-base` | vision worker | `VISION_MODEL` | ~470 MB | Hugging Face cache | downloaded on first use |
| `BAAI/bge-small-en-v1.5` | embedder, `scripts/search.py` | `EMBED_MODEL` | ~130 MB | Hugging Face cache | downloaded on first use |
| `qwen2.5:3b` | summarizer | `LLM_MODEL` | ~2 GB | Ollama | `ollama pull qwen2.5:3b` |
| RapidOCR | vision worker | - | small | inside the pip package | nothing to download |

The Hugging Face cache is `~/.cache/huggingface` (or `HF_HOME`; in containers it is the `models` volume). Confirm what is there, from `local/`, before the first run:

```bash
python scripts/check_models.py              # report only: ok / MISSING for each model, exit code 1 if any is missing
python scripts/check_models.py --download   # fetch the missing Hugging Face models now (Ollama's model: ollama pull)
```

Downloading ahead of time avoids a long first run and shows network or certificate problems early. Behind a proxy that re-signs HTTPS, load the CA paths first (`set -a; source ssl.env; set +a`, see `ssl.env.example`). After everything is downloaded you can set `HF_HUB_OFFLINE=1` so the workers never touch the network. In containers, check the `models` volume with `docker compose --profile workers run --rm embedder python scripts/check_models.py`.

## Run the workers in terminals

This assumes steps 1 to 4 above are done (venv, infrastructure, topics and bucket, models).

Kafka UI is at http://localhost:8080 and the object-store console at http://localhost:9001.

The summarizer needs a local LLM server. Install [Ollama](https://ollama.com/download) and pull the model once (about 2 GB):

```bash
ollama pull qwen2.5:3b          # Ollama listens on http://localhost:11434
```

Run the pipeline, each worker in its own terminal. In every terminal first `cd local` and `source .env/bin/activate`. The workers read `local/infra/.env` by themselves.

```bash
python -m services.audio_worker.worker      # terminal 1
python -m services.frame_extractor.worker   # terminal 2
python -m services.vision_worker.worker     # terminal 3 (start more copies to go faster)
python -m services.chunk_builder.worker     # terminal 4 (chunks, for search)
python -m services.timeline_builder.worker  # terminal 5 (whole-video transcript JSON)
python -m services.summarizer.worker        # terminal 6 (short summary; needs Ollama running)
python -m services.embedder.worker          # terminal 7 (one vector per chunk, for search)

python scripts/ingest_video.py "<video url>"             # terminal 8: download here, store, start the pipeline; prints the video_id
python scripts/ingest_video.py --file path/to/video.mp4   # or a local file
```

`ingest_video.py --no-announce` stores the video and registers it without starting the pipeline (the workers do nothing until it is announced). To go through Kafka instead, run `python -m services.downloader.worker` (terminal route only; there is no downloader container) and submit with `python scripts/submit_video.py "<video url>"`.

If the Postgres volume was created before the embedding tables (`006`) existed, run `python scripts/apply_sql.py` once. If the topics were created before `timeline.ready`, `chunk.ready` or `chunk.embedded` existed, run `python scripts/create_topics.py` again. To start completely clean, `docker compose down -v` (from `local/infra`) deletes the volumes, including all stored data, and then you repeat the first-run steps.

## Or run the workers in containers

The same workers can run as containers instead of one terminal each. You still need step 1 (the venv, because `ingest_video.py` runs on the host) and the `.env` file from step 2. The `docker compose --profile workers up` below then starts the infrastructure, creates the topics, bucket and tables (the `init` job) and starts every worker, so steps 3 and 5 are not needed; the models download on first use (step 4 is optional, see Models for the container check). The workers are behind a compose profile:

```bash
cd local/infra
cp .env.example .env                                  # once
docker compose --profile workers up -d --build        # infra + setup job + all workers
docker compose --profile workers up -d --scale vision-worker=3   # more vision workers
docker compose --profile workers logs -f vision-worker
docker compose --profile workers down                 # stop (the models volume is kept)

cd ..                                                 # back to local/
python scripts/ingest_video.py "<video url>"          # on the host: downloads with your own network and starts the pipeline
```

- A one-shot `init` service creates the topics and bucket and applies the SQL before any worker starts.
- Four images are built from `local/Dockerfile`: `light` (builders, summarizer), `media` (frame extractor, audio worker), `vision` (CPU) and `embed` (the embedder and the search script). The Whisper, Florence-2 and embedding models are downloaded on first use into the `models` volume, so a restart does not download them again.
- The summarizer reaches Ollama on the host, which must listen on all interfaces: `OLLAMA_HOST=0.0.0.0 ollama serve`. With the systemd service, add `Environment="OLLAMA_HOST=0.0.0.0"` through `sudo systemctl edit ollama` and restart it. Check with `ss -ltn | grep 11434`: `127.0.0.1:11434` is too narrow (`curl localhost:11434` works from the host, but the container gets `Connection refused`); it should show `*:11434` or `0.0.0.0:11434`. Also run `ollama list` to confirm `qwen2.5:3b` is pulled.
- A failed summary is **not retried** (`max_attempts=1`, because a CPU call can take minutes), and the failure goes to `pipeline.errors`. After fixing the cause, rewind the group so the worker reads `timeline.ready` again: `docker compose stop summarizer`, then `kafka-consumer-groups.sh --group vidpipe-summary --topic timeline.ready --reset-offsets --to-earliest --execute` (same way as for the embedder, `--bootstrap-server localhost:19092` inside `vidpipe-kafka`), then `docker compose --profile workers up -d summarizer`.
- On a network that re-signs HTTPS, copy the CA certificate (a `.crt` file) into `local/ca/` before building (it is git-ignored), and, for `ingest_video.py` on the host, set `YTDLP_NO_CERTIFI=1` in `local/infra/.env`.

## Check the result in Postgres

Open a SQL prompt (the user, password and database come from `local/infra/.env`; the defaults are all `vidpipe`):

```bash
docker exec -it vidpipe-postgres psql -U vidpipe -d vidpipe
```

`ingest_video.py` printed your `video_id`; to list the ones the pipeline knows: `SELECT video_id, filename, source_url FROM videos;`. A healthy run goes in this order: `video_progress` shows the keyframes and described frames growing, then `audio_segments`, `chunks` and `video_timelines` fill in, then `chunk_embeddings` and `video_summaries`. Anything that failed shows in `processing_runs` and in the `pipeline.errors` topic in Kafka UI.

```sql
SELECT start_s, end_s, text FROM audio_segments WHERE video_id = '<video_id>' ORDER BY start_s;
SELECT stage, status, attempts, error FROM processing_runs WHERE video_id = '<video_id>';

-- what is on screen, with derived end times, and how far the video has got
SELECT start_s, end_s, caption FROM visual_segments_timed WHERE video_id = '<video_id>' ORDER BY start_s;
SELECT * FROM video_progress WHERE video_id = '<video_id>';   -- frames_described + frames_failed should reach keyframe_count

-- the whole-video transcript: where the JSON is stored (open it in the object-store console, or download it)
SELECT timeline_uri, audio_segment_count, visual_segment_count FROM video_timelines WHERE video_id = '<video_id>';

-- the short summary written by the local LLM
SELECT model, summary FROM video_summaries WHERE video_id = '<video_id>';

-- the chunks that will be embedded: speech + scene + on-screen text per time window
SELECT chunk_idx, start_s, end_s, text FROM chunks WHERE video_id = '<video_id>' ORDER BY chunk_idx;
```

## Embeddings and semantic search

These need the embedder worker running (the first chunk loads the model, about 130 MB for the default). Check progress:

```sql
SELECT model, dim, count(*) FROM chunk_embeddings GROUP BY model, dim;   -- one row per model; count = chunks embedded
SELECT chunks, (SELECT count(*) FROM chunk_embeddings e JOIN chunks c USING (chunk_id) WHERE c.video_id = p.video_id) AS embedded
FROM video_progress p WHERE video_id = '<video_id>';                     -- the two numbers should become equal
```

```bash
python scripts/search.py "what is said about stress at work"        # from local/: nearest chunks, with timestamps
python scripts/search.py "stress" --video <video_id> --limit 10
```

The embedder needs the `chunks` rows to exist first, so it starts producing vectors once the chunk builder has run (the video must be fully described). If `chunk_embeddings` stays empty, check, in order: the embedder terminal for errors, `check_models.py` for the model, and that `chunks` has rows for the video.

To try `BAAI/bge-m3` (1024 dimensions, larger and slower, no query prefix): set `EMBED_MODEL=BAAI/bge-m3` for the embedder and `search.py` (in `local/infra/.env` for containers), and run `check_models.py --download`. New videos are embedded with it from then on. Videos already processed are **not** embedded again automatically: the chunk builder emits `chunk.ready` only when chunks change, so re-running it on unchanged chunks does nothing. To embed an existing video with the new model, either rewind the embedder's consumer group so it reads `chunk.ready` again (below), change `CHUNK_WINDOW_S` or `CHUNK_OVERLAP_S` (a new chunk version means new chunks and new events), or submit it as a new video.

With containers, set `EMBED_MODEL=BAAI/bge-m3` in `local/infra/.env` (the full Hugging Face id), then recreate the service with `docker compose up -d embedder`: `restart` does not re-read `.env`. Check it with `docker compose exec embedder env | grep EMBED_MODEL`. Keep the `EMBED_MODEL` of your shell (used by `search.py`) equal to the container's, or pass `--model`; otherwise search says `no embedded chunks for model ...`. Do this before a video's chunks are built, so one video is not split across two models. To re-embed finished videos, rewind the group (the embedder skips chunks that already have a vector for its model, so this is safe; the first chunk downloads the model):

```bash
docker compose stop embedder
docker exec vidpipe-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 \
  --group vidpipe-embed --topic chunk.ready --reset-offsets --to-earliest --dry-run   # then --execute
docker compose up -d embedder
```

Old messages whose chunks were rebuilt log `no longer exists, skipping`; that is harmless. Search works without an index. For a large collection add an index for that model, as `006_embeddings.sql` does for the default:

```sql
CREATE INDEX IF NOT EXISTS idx_chunk_embeddings_bge_m3 ON chunk_embeddings
    USING hnsw ((embedding::vector(1024)) vector_cosine_ops) WHERE model = 'BAAI/bge-m3';
```

The query is embedded with the same model as the chunks (`EMBED_MODEL`). Changing `EMBED_MODEL` leaves the old vectors in place and embeds newly built chunks with the new model (see the note above for existing videos). With containers: `docker compose --profile workers run --rm embedder python scripts/search.py "your query"`.

## Verifying a full run

Do this once on a short video, with the infrastructure up and every worker running (terminals or containers), to show the pipeline works end to end and that pgvector is in use. From `local/`:

```bash
python scripts/ingest_video.py "<video url>"            # note the video_id it prints
pytest                                                   # with Postgres up, the database tests run instead of being skipped
python scripts/search.py "<something said in the video>" --video <video_id> --limit 5
```

```sql
SELECT extname, extversion FROM pg_extension WHERE extname = 'vector';   -- the pgvector extension is installed
SELECT stage, status FROM processing_runs WHERE video_id = '<video_id>'; -- every stage 'succeeded'; no 'failed' row
SELECT * FROM video_progress WHERE video_id = '<video_id>';               -- frames_described = keyframe_count, chunks = embedded
SELECT model, dim, count(*) FROM chunk_embeddings GROUP BY model, dim;   -- one row per model, 384 for the default and 1024 for bge-m3
```

The run passes when: every stage succeeded, the `pipeline.errors` topic is empty in Kafka UI, `chunks` equals `embedded`, `pytest` reports no skipped database tests, and `search.py` returns timestamped chunks from the video. Record the run with the report below. Only then update the status rows in [Status and next steps](#status-and-next-steps).

**Run record (local, containers):** 54 min lecture (3242 s, 3001 keyframes, 1149 audio segments), 93 chunks, all embedded with `bge-small` and with `bge-m3`. Total about 4 hours on a CPU VM from submit to the last stage; per-stage times were not noted at the time (the [run report](#record-a-run) can recover some of them if that database still exists), but the vision stage (Florence-2 on every keyframe) is the slow one, and `chunks` stays 0 until it finishes.

A second run, a 48 min lecture, is compared stage by stage with Databricks in [`docs/benchmark-local-vs-databricks.md`](../docs/benchmark-local-vs-databricks.md).

### Record a run

From `local/`, with Postgres up. The `stage_timings` table comes from `sql/007_run_timings.sql`; on a database created before it, run `python scripts/apply_sql.py` once.

```bash
python scripts/run_report.py <video_id>                  # latest ingest of this video
python scripts/run_report.py <video_id> --run <run_id>   # an older run
python scripts/run_report.py <video_id> --no-save        # report only, no write to stage_timings
```

It prints a Markdown record, writes it to `local/runs/<video_id>_<run>.md` and saves the timings to `stage_timings`. It works on past runs, as long as the database still has them.

- **Verdicts** are given separately for "ingest to semantic search" and for "transcript and summary". They cover only what the database shows: the report lists the Kafka error topic, `pytest` and search quality as boxes to tick by hand.
- **Data checks are per video, not per run.** Counts such as chunks and vectors are what is stored now, even when an earlier run made them.
- **Each timing has a basis**, and an unknown time stays empty:

| Basis | Meaning | Typical stages |
|---|---|---|
| `tracked` | start and finish were both recorded | download, audio, frames, summary |
| `finish_only` | only the finish is known | chunks, timeline |
| `window` | derived from other stages' times, so it includes waiting | vision, embed, total |
| `unavailable` | nothing usable was stored | any |

All times are clock times. Stages overlap and share the CPU, so do not add them up, and do not read a `window` as model time. A replayed stage keeps its first start, so its elapsed time can look too long. Reporting a run again updates its rows, but never replaces a stored time with `unavailable`.

```sql
SELECT stage, model, basis, elapsed_s, note FROM stage_timings
WHERE video_id = '<video_id>' AND run_id = '<run_id>' ORDER BY finished_at;
```

## Choose the keyframe threshold

Vision time grows with the number of keyframes, so this is the cheapest way to make a run faster. The 54 min lecture kept 3001 of about 3240 samples with the default threshold of 8, so almost nothing was filtered. From `local/`:

```bash
python scripts/tune_keyframes.py talk.mp4                                              # count per threshold
python scripts/tune_keyframes.py talk.mp4 --thresholds 16 24 --save-frames /tmp/kf     # look at what is kept
```

Set the choice as `DIFF_THRESHOLD` in `local/infra/.env` (and `docker compose --profile workers up -d frame-extractor` to apply it), then ingest the video again: old frame descriptions are removed by the frame extractor. The right value depends on the video. On the 60 s demo clip, 8 keeps 54% of the samples and 20 keeps 30%.

## Analytics views

`sql/009_marts.sql` adds views for questions across videos. Timings appear after `run_report.py` has recorded a run.

```sql
SELECT title, keyframes_per_video_min, elapsed_s_per_video_min FROM mart_video_processing;
SELECT * FROM mart_stage_performance ORDER BY elapsed_s_per_video_min DESC;
SELECT * FROM mart_stage_reliability;
SELECT label, screen_time_s, share_of_video FROM mart_object_screen_time WHERE video_id = '<video_id>' ORDER BY 2 DESC;
```

## Failures and tests

**Upgrading an existing database:** run `python scripts/apply_sql.py` once **before** starting the new workers; they need the tables from `008_reliability.sql`. With containers, `docker compose --profile workers up -d --build` does it through the `init` service.

A frame that fails for good shows as `frames_failed` in `video_progress`, with the reason in `visual_segments.error`. The video still finishes if at most 5% of its frames failed (`MAX_FAILED_FRAME_RATIO`).

Failures land on the `pipeline.errors` topic (visible in Kafka UI) and as a `failed` row in `processing_runs`. Tests: `pytest` from `local/` (the database tests are skipped when Postgres is not running).

## Known constraints

- **CPU only**, which keeps it portable but slow for long videos. For GPU numbers see the [comparison with Databricks](../docs/benchmark-local-vs-databricks.md).
- **Memory is tight on a small VM.** Whisper, Florence-2 and the summary LLM each need RAM. Run the summarizer after the vision workers have finished, or use a smaller model (`LLM_MODEL=qwen2.5:1.5b`).
- **YouTube downloads** need a JavaScript runtime (Deno 2+ or Node 20+) and `yt-dlp[default]`.
- **Florence-2 pins**: `transformers==4.49.0`, `trust_remote_code`, eager attention, `use_cache=False`.

## Status and next steps

The pipeline has been run from ingest to semantic search, transcript and summary on a 48 min lecture ([run and timings](../docs/benchmark-local-vs-databricks.md)). That run was made before the event-delivery and failed-frame changes, which have their own row below.

| Area | Status |
| --- | --- |
| Audio transcription notebook (faster-whisper) | Working |
| Single-image CV + OCR notebook | Working |
| Video notebook: audio + keyframe visuals + OCR, merged timeline JSON | Working |
| Video download (yt-dlp) in the setup notebook | Working |
| Local infra definition (Kafka, S3-compatible store, Postgres + pgvector via Docker Compose) | Verified in the run to semantic search |
| Topic config + idempotent topic-creation script | Verified in the run to semantic search |
| Message schemas, Postgres/S3/Kafka helpers, quality checks (`src/vidpipe`) | Unit-tested; used in the run to semantic search |
| Ingest (`scripts/ingest_video.py`: download or take a file, store, announce) | Verified in the run to semantic search |
| Audio worker (ffmpeg + faster-whisper) | Verified in the run to semantic search (1149 audio segments on the 54 min lecture) |
| Downloader worker and `submit_video.py` (optional route through Kafka) | Written |
| Frame extractor and vision worker (Florence-2 + OCR) | Verified in containers on a 54 min lecture (3001 keyframes) |
| Chunk builder (time-window chunks of speech, scene and on-screen text) | Verified in containers (93 chunks for the 54 min lecture). It builds only once the whole video is described, so on a long video `chunks` stays 0 until the vision stage finishes |
| Timeline builder (whole-video transcript JSON, same shape as the notebook output) | Run end to end on the 48 min lecture |
| Summarizer (local LLM through Ollama: short summary with key moments, from the transcript) | Run end to end with `qwen2.5:3b` on the 48 min lecture, on the second attempt: the first failed until Ollama was restarted by hand (see the `OLLAMA_HOST` setup in [containers](#or-run-the-workers-in-containers)) |
| Embedder (sentence-transformers, default `BAAI/bge-small-en-v1.5`: one vector per chunk in pgvector) and the `scripts/search.py` semantic search | Verified end to end in containers with both `bge-small` and `bge-m3` (93 of 93 chunks embedded with each); search returns sensible timestamped chunks, but short keyword-like queries do not always rank the exact phrase first (hybrid search would help) |
| Run report (`scripts/run_report.py`) and `stage_timings` table | Run against the pipeline database on the 48 min lecture |
| Event delivery, re-extraction and failed-frame handling (`008_reliability.sql`), analytics views (`009_marts.sql`) | Tests pass on a plain Postgres with a faked Kafka; not yet run in the full stack |
| Postgres schema | Tables for `videos`, `processing_runs`, audio, visual, chunk, timeline and embeddings (with views for segment end times and per-video progress); those on the path to semantic search are verified |

The notebooks are the proof of the extraction logic; the Kafka services move the same logic into independent, scalable workers.

Next:

1. Run the full stack again with the event-delivery and failed-frame changes, and with a higher keyframe threshold.
2. Record a scaling benchmark (1 versus N vision workers) with that threshold.
3. Compare search quality between embedding models on more queries. Topical queries land on the right region, but a short exact-phrase query ranked it only 5th, so hybrid search (vector + Postgres full-text) is a possible step.
