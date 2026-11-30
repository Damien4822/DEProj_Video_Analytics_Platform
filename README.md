# Video Analytics Platform

## Overview

This project demonstrates data-engineering concepts through a pipeline that turns a video into searchable, structured text, aligned on one timeline:

| Channel | Question | Tool |
| --- | --- | --- |
| Audio | What is being said, and when? | [faster-whisper](https://github.com/SYSTRAN/faster-whisper) |
| Visuals | What is on screen, and when does it change? | Florence-2 (caption + object detection) on selected keyframes |
| On-screen text | What is written in the frame? | [RapidOCR](https://github.com/RapidAI/RapidOCR) |

From these results it builds a whole-video transcript, a short summary written by a local LLM, and embedded chunks for semantic search with timestamps.

The logic started as single-machine notebooks, became an event-driven Kafka pipeline running locally, with cloud variants built on the same shared code. The default setup is **CPU-friendly**, so it runs on a laptop or a small VM; a GPU is an optional optimisation.

The project emphasises event-driven architecture, idempotent processing, data modelling, infrastructure as code and design for scaling.

---

## Architecture overview

1. **Ingest**: download a video (or take a file), store it in object storage and announce it on Kafka.
2. **Extract**: transcribe the audio; pick keyframes, then describe them and read their text.
3. **Combine**: align the results on time into a whole-video transcript and into overlapping chunks.
4. **Serve**: summarise the transcript, and embed the chunks into pgvector for search.

```mermaid
flowchart LR
    V([Video]) --> I[Ingest]
    I --> A[Speech to text]
    I --> F[Keyframes<br/>caption, objects, OCR]
    A --> T[Transcript]
    F --> T
    A --> C[Chunks]
    F --> C
    T --> S[Summary<br/>local LLM]
    C --> E[Embeddings<br/>semantic search]
```

Each stage is a worker that reads one Kafka topic and writes the next. Messages carry storage URIs, not payloads. The topic flow, design decisions, data model and scaling design are in [`docs/architecture.md`](docs/architecture.md).

---

## Repository structure

```
.
├── src/vidpipe/     shared pipeline code
├── local/           the pipeline on one machine (Docker Compose + workers)
├── clouds/          cloud variants, one folder per platform
├── docs/            architecture and design
└── pyproject.toml   makes `vidpipe` installable
```

| Folder | What it means | Read |
| --- | --- | --- |
| `src/vidpipe/` | The processing logic, kept independent of where it runs: message schemas, Kafka/S3/Postgres helpers, quality checks, keyframes, chunking, timeline, summary and model interfaces. The local workers and the Databricks notebooks import from it. | |
| `local/` | The reference implementation: infrastructure, one folder per worker, SQL schema, scripts, tests and the original notebook experiments (`demo/`). | [`local/README.md`](local/README.md) |
| `clouds/` | The move off one machine. Each platform has its own Terraform and credentials: `databricks/` and `aws/`. | [`clouds/README.md`](clouds/README.md) |
| `docs/` | How the pipeline works and why. | [`docs/architecture.md`](docs/architecture.md) |

To run it, follow the README of the target: [local](local/README.md) or [cloud](clouds/README.md).

---

## Disclaimer

This project is developed for **educational and portfolio purposes only**; it is not a product and is non-commercial. It demonstrates data-engineering architecture and design.

It is not affiliated with, endorsed by, or sponsored by any video platform, content owner, model provider or cloud vendor referenced here.

Some of the videos used for testing come from sources whose licence terms for commercial use are unclear, so **no media files are included or redistributed** (they are git-ignored), and the outputs should not be used commercially. Only a small sample transcript JSON is committed. If you run the project, use media you have the right to use. Users are responsible for complying with the terms of service of any external platform and the licences of any model they use.
