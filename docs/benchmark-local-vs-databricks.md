# Benchmark: local CPU vs Databricks

One lecture, processed end to end by the local Kafka pipeline on CPU and by the Databricks notebooks, with the same `src/vidpipe` code.

## Result

- **From stored video to searchable chunks and transcript: about 4 h 03 min locally, about 50 min of stage time on Databricks**, roughly 4.8 times less. The two are measured differently (see [Limits](#limits)), so read the ratio as an indication.
- **The gain comes mostly from the GPU.** Vision takes most of the time on both sides, and it is about 5.6 times faster on the Databricks GPU. This compares a GPU with a CPU, not one platform with the other.
- **Databricks was slower at extracting keyframes**, by about 7 times.
- **The outputs agree**: same number of keyframes and chunks, and 4% fewer audio segments on Databricks.

## Setup

| | Local | Databricks |
|---|---|---|
| Video | [2017 Personality 09: Freud and the Dynamic Unconscious](https://youtu.be/YFWLwYyrMRE), 48 min 22 s (2901.7 s) | the same video |
| How it runs | Kafka workers; stages overlap and share the CPU | Notebooks 01 to 05 on Free Edition serverless, one after another |
| Audio | faster-whisper on CPU (`small` is the default; the run record does not name the model) | faster-whisper `small` on GPU |
| Vision | Florence-2 and OCR on CPU (`Florence-2-base` is the default; not named in the record) | `Florence-2-base` on GPU, and OCR |
| Embeddings | `BAAI/bge-m3` | `BAAI/bge-m3` on CPU |
| Summary | `qwen2.5:3b` through Ollama | not ported |

## Time per stage

| Stage | Local | Databricks | Local / Databricks | What the local time is |
|---|---|---|---|---|
| Keyframes | 53.9 s | 379.6 s | 0.14 | measured |
| Audio | 10 min 24 s | 93.1 s (GPU) | 6.7 | measured, while vision used the same CPU |
| Vision | 3 h 40 min 21 s | 39 min 16 s (GPU) | 5.6 | upper bound, includes waiting |
| Chunks | finish only | 10.8 s | - | |
| Transcript | finish only | 10.8 s | - | |
| Embeddings | 21 min 31 s | 160.8 s | 8.0 | window from chunks built to last vector, includes waiting |
| **Stored video to last vector** | **4 h 02 min 46 s** (clock time) | **50 min 11 s** (sum of stages) | **4.8** | |
| Per minute of video | 301 s | 62 s | 4.8 | |

Local only: the download took 3 min 39 s, and the summary 1 h 38 min 35 s including a failed first attempt. The whole local run took 5 h 23 min 30 s.

## Output

| | Local | Databricks |
|---|---|---|
| Keyframes, all described | 2367 | 2367 |
| Audio segments | 539 | 520 |
| Chunks (45 s window, 10 s overlap) | 83 | 83 |
| Chunks embedded | 83 | 83 |
| Transcript | stored | stored, 3.78 MB of JSON |
| Summary | stored, on the second attempt | not ported |

The audio difference was not investigated. Two known differences are the number format (`int8` on CPU, `float16` on GPU by default) and the input: the local worker extracts a WAV file first, Databricks reads the video directly.

## What it means

- **Vision is the stage to improve.** It is 78% of the Databricks stage time: about 1.0 s per keyframe there, and at most 5.6 s locally.
- **Fewer keyframes would help both sides.** The filter kept 2367 frames from about 2900 seconds sampled once per second, roughly 82%, so it removes little on this lecture.
- **The GPU is not needed for every stage.** Keyframes, chunks, transcript and embeddings took about 9 min in total on Databricks without using it.
- **The embedding gap is not a hardware result.** Locally the summary LLM started at the same moment and shared the CPU, and the worker embeds one chunk per message, while the notebook embeds in batches. How much each contributes was not measured.
- **Slow keyframe extraction on Databricks is unexplained.** Reading the video from, and writing 2367 images to, a Unity Catalog volume is a likely cause, but it was not tested.

## Limits

- One video and one run on each side, so there is no measure of variation.
- Local time is clock time with overlapping stages. The Databricks figure adds up the stages and leaves out pauses between notebooks and most environment and package setup.
- The CPU, the number of vision workers, the GPU model and the cost of either run were not recorded.
- The local summary first failed, and Ollama had to be restarted by hand. The other checks on the local record passed, except that a full `pytest` run was not confirmed.
- Search quality was tried on the local side only. "what is said about pregnancy pills" returned five neighbouring chunks on the birth control pill between 09:55 and 13:00, the best at 11:40-12:25 with a score of 0.535.

## Source records

**Local**: `scripts/run_report.py`, video `a154f48b-b45f-580b-8ad2-8ce190ac874a`, run `8132313c-119c-44b8-8615-265ceac972d3`, generated 2026-12-01 13:48:54 UTC. Every database check passed. What each basis means is in [`local/README.md`](../local/README.md#record-a-run).

| Stage | Basis | Started (UTC) | Finished (UTC) | Elapsed | Note |
|---|---|---|---|---|---|
| download | tracked | 2026-12-01 08:08:43 | 2026-12-01 08:12:22 | 3 min 39 s | |
| audio | tracked | 2026-12-01 08:12:23 | 2026-12-01 08:22:47 | 10 min 24 s | |
| frames | tracked | 2026-12-01 08:12:23 | 2026-12-01 08:13:17 | 53.9 s | |
| vision | window | 2026-12-01 08:13:17 | 2026-12-01 11:53:38 | 3 h 40 min 21 s | upper bound: frames finished to first builder finished |
| chunks | finish_only | - | 2026-12-01 11:53:38 | - | |
| embed (BAAI/bge-m3) | window | 2026-12-01 11:53:38 | 2026-12-01 12:15:09 | 21 min 31 s | chunks built to last vector |
| timeline | finish_only | - | 2026-12-01 11:53:38 | - | |
| summary | tracked | 2026-12-01 11:53:38 | 2026-12-01 13:32:14 | 1 h 38 min 35 s | 2 attempts, from the first start |
| total | window | 2026-12-01 08:08:43 | 2026-12-01 13:32:14 | 5 h 23 min 30 s | includes waiting and pauses |

**Databricks**: the `stage_timings` table for `YFWLwYyrMRE.webm`. Every stage succeeded. The run date was not noted.

| Stage | Model | Elapsed | Note |
|---|---|---|---|
| frames | | 379.6 s | 2367 keyframes of 2901.7 s video |
| audio | whisper small | 93.1 s | device cuda, 520 segments |
| vision | microsoft/Florence-2-base | 2355.6 s | 2367 frames this run, device cuda |
| chunks | | 10.8 s | version w45-o10, 83 chunks |
| timeline | | 10.8 s | 3.78 MB transcript JSON |
| embed | BAAI/bge-m3 | 160.8 s | 83 chunks this run, device cpu |
