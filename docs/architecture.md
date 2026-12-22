# Architecture and design

How the pipeline works and why it is built this way. For the project overview see the [root README](../README.md); for how to run it see [`local/`](../local/README.md) and [`clouds/`](../clouds/README.md).

## How extraction works (notebook stage)

`local/demo/video/video_processing.ipynb` runs two independent branches and merges them by time overlap.

```mermaid
flowchart TD
    V[Video file<br/>mp4] --> A1[ffmpeg<br/>extract mono 16 kHz wav]
    V --> K[OpenCV keyframe selection<br/>sample 1 fps, keep a frame when it<br/>differs from the last kept frame]

    A1 --> W[faster-whisper<br/>speech to text with timestamps]
    W --> AS[audio_segments<br/>start, end, text]

    K --> F[Florence-2-base<br/>caption + object detection]
    K --> O[RapidOCR<br/>text in frame]
    F --> VS[visual_segments<br/>start, end, caption, objects, ocr]
    O --> VS

    AS --> M[Merge by time overlap]
    VS --> M
    M --> J[(transcript.json<br/>audio_segments, visual_segments,<br/>timeline, language, duration, fps)]
```

Why keyframes instead of every frame: running a vision model on all frames is wasteful, since most consecutive frames are near-identical. Frames are sampled at 1 fps and a frame is kept only when it differs enough from the last kept one (downscaled grayscale diff, threshold 8). Each visual segment lasts from its keyframe until the next one.

## Pipeline architecture (Kafka)

The notebooks are sequential and single-process. The pipeline is event-driven: each stage is a worker that reads one topic and writes the next. Messages carry **storage URIs, not payloads**, so large files stay in object storage.

```mermaid
flowchart LR
    U([Video URL]) --> T1[[video.requested]]
    T1 --> DL[downloader]
    DL -->|video file| S3[(S3-compatible store)]
    DL --> T2[[video.stored]]

    T2 --> AW[audio_worker<br/>ffmpeg + faster-whisper]
    T2 --> FE[frame_extractor<br/>keyframes]

    AW --> T3[[audio.done]]
    FE --> T4[[frame.extracted]]
    T4 --> VW[vision_worker x N<br/>Florence-2 + OCR]
    VW --> T5[[frame.described]]

    T3 --> CB[chunk_builder<br/>aggregate + align on time]
    T5 --> CB
    CB --> T6[[chunk.ready]]
    T6 --> EM[embedder]
    EM --> T7[[chunk.embedded]]
    T7 --> PG[(Postgres + pgvector)]

    T3 --> TB[timeline_builder<br/>whole-video transcript]
    T5 --> TB
    TB -->|transcript.json| S3
    TB --> T8[[timeline.ready]]
    T8 --> SM[summarizer<br/>local LLM via Ollama]
    SM --> T9[[summary.ready]]
    SM --> PG

    DL -.error.-> ERR[[pipeline.errors]]
    AW -.error.-> ERR
    VW -.error.-> ERR
    CB -.error.-> ERR
    TB -.error.-> ERR
    SM -.error.-> ERR
    EM -.error.-> ERR
```

### Two parallel outputs

Once a video is complete (audio finished, keyframes extracted, every keyframe described), two independent workers read the same results from Postgres, each in its own consumer group:

| Output | Worker | Shape | Purpose |
| --- | --- | --- | --- |
| **Transcript** | `timeline_builder` | One JSON per video in object storage (`timeline/<video_id>/transcript.json`): `audio_segments`, `visual_segments` (caption, objects, OCR), and a merged `timeline` of speech, caption and on-screen text per keyframe. Same shape as the notebook output. | Reading what happens in the video, start to end |
| **Chunks** | `chunk_builder` | 45 s windows (10 s overlap) in the `chunks` table, each with one combined text, later embedded | Semantic search, with timestamps |

The transcript is the complete record of the video. Chunks overlap on purpose, so they are not meant to be concatenated into a transcript. Neither worker depends on the other, and a failure in one does not block the other. Both use the same completeness check (`db.is_complete`).

In the transcript's `timeline`, a sentence that spans several keyframes appears in each of their entries (the notebook behaves the same). `audio_segments` holds each sentence once.

### Short summary (local LLM)

The summarizer is a third consumer of the finished video, but it works on the transcript, not on Postgres tables. It reads `timeline.ready`, loads `transcript.json` from object storage and turns it into timestamped notes, one line per keyframe:

```
[00:00-00:15] Scene: a logo. On-screen: TED. Speech: A few years ago, I felt like I was stuck in a rut...
```

A local LLM served by [Ollama](https://ollama.com) (default `qwen2.5:3b`, a size that fits a CPU VM with a few GB of free RAM) writes a 3-5 sentence summary plus up to 5 key moments, each with its timestamp. The result goes to `video_summaries`.

- **Long videos use map-reduce.** Notes are packed into batches of `SUMMARY_BATCH_CHARS` (default 8000). If there is more than one batch, each is summarised, then the partial summaries are summarised again. The loop stops with an error if the text does not shrink, instead of calling the LLM forever.
- **The LLM call is skipped when nothing changed.** The summary stores the hash of the transcript and the model name it was made from. A redelivered message, or a rebuilt but identical transcript, does not call the model again.
- **A sentence is written once in the notes**, on the first keyframe it overlaps, so the model does not read repeated speech.
- **The model is behind one `generate(prompt, system)` method** (`vidpipe/models/llm.py`). Change `LLM_MODEL` for another Ollama model, or add a class for another runtime.
- Summaries from a 3B model can contain mistakes: it only sees machine-generated notes (speech recognition and captions), so treat it as an aid for reading, not as ground truth.

### Design decisions

- **Persistent, generically named topics** (`video.requested`, `chunk.ready`, ...), not one set of topics per run. A video is identified by the message key (`video_id`) and the message envelope. Topics are created by a script (`local/scripts/create_topics.py`) from `local/config/pipeline.yaml`, not by Docker Compose, so the topic set is versioned config and auto-creation is disabled (a typo in a topic name fails instead of silently creating a new topic).
- **Key by `video_id`** so all messages of one video stay ordered within a partition. The frame topics key by `video_id + frame_idx` to spread frames across workers.
- **Idempotent consumers**: every write is an upsert on a deterministic ID, so a redelivered message cannot create duplicates (Kafka is at-least-once).
- **Events are not lost between the database and Kafka.** The builders note in `output_events`, in the same transaction as their output, that events are owed, and settle it once Kafka has them. If sending fails, the retry or the next message for that video sends them, although the output is unchanged. A crash in between can send them twice, which the consumers tolerate.
- **Re-extraction replaces the frame set.** When a video's keyframes are extracted again (for example with another threshold), descriptions of frames that are no longer keyframes are deleted, and messages of the earlier extraction are skipped when their frame count differs.
- **Completion is read from the database, not held in a worker.** The extractor stores `keyframe_count`, the audio worker stores `audio_segment_count`, and the builders compare them with what has arrived. The builders keep no state, so they can be restarted or run twice.
- **Out-of-order tolerant**: parallel workers finish in any order. Workers emit only a `start_s`; the aggregator derives each segment's end from the next start.
- **Dead-letter topic** (`pipeline.errors`) with an envelope that records the failed stage, original message and error, so failures are inspectable and replayable.
- **One bad frame does not block a video.** A frame that fails for good leaves a placeholder row with its error, and the builders finish without it. If more than `MAX_FAILED_FRAME_RATIO` (5%) of the frames fail, the video is held back, because the fault is then in the stage and not in a frame. Replaying the frame replaces the placeholder and rebuilds the outputs.
- **Swappable models**: transcription, vision and embedding models sit behind small interfaces (`src/vidpipe/models`), and the embedding model name is stored with each vector, so vectors of several models can sit side by side and the model can change without a migration.
- **`max.poll.records=1`** for the heavy workers so one slow frame does not hold back a large batch.

## Data model

Postgres schema (`local/sql`). Vectors live in their own table so the embedding model can change without touching the metadata. In `chunk_embeddings` the key is `(chunk_id, model)` and the vector column has no fixed size; an HNSW index on a cast covers one model (the default one), and searches work without an index too.

```mermaid
erDiagram
    videos ||--o{ processing_runs : has
    videos ||--o{ stage_timings : has
    videos ||--o{ audio_segments : has
    videos ||--o{ visual_segments : has
    visual_segments ||--o{ detected_objects : contains
    visual_segments ||--o{ ocr_items : contains
    videos ||--o{ chunks : has
    videos ||--o| video_timelines : has
    videos ||--o| video_summaries : has
    chunks ||--o{ chunk_embeddings : embedded_as

    videos {
        uuid video_id PK
        text title
        text source_url
        text source
        float duration_s
        text language
    }
    processing_runs {
        uuid run_id PK
        uuid video_id FK
        text stage
        text status
        timestamptz started_at
    }
    stage_timings {
        uuid video_id FK
        uuid run_id
        text stage
        text basis
        float elapsed_s
    }
    audio_segments {
        uuid video_id FK
        float start_s
        float end_s
        text text
    }
    visual_segments {
        uuid video_id FK
        float start_s
        float end_s
        text caption
    }
    detected_objects {
        text label
        float score
        json bbox
    }
    ocr_items {
        text text
        float score
        json bbox
    }
    chunks {
        text chunk_id PK
        uuid video_id FK
        float start_s
        float end_s
        text text
    }
    video_timelines {
        uuid video_id PK
        text timeline_uri
        text content_sha256
        int audio_segment_count
        int visual_segment_count
    }
    video_summaries {
        uuid video_id PK
        text summary
        text model
        text source_sha256
    }
    chunk_embeddings {
        text chunk_id FK
        text embedding_model
        vector embedding
    }
```

Videos have no universal field set, so the `videos` table keeps general metadata (name, source, link, duration, language) and the content-specific detail lives in the segment tables. `chunk_id` is deterministic (derived from `video_id` and the time range), which makes re-runs idempotent. `video_timelines` only points to the transcript JSON in object storage and holds its hash, so a rebuild that produces identical output is recognised and emits no event. `video_summaries` keeps the summary text with the model and transcript hash it came from. `stage_timings` is written by the run report, not by the workers: it keeps what is known about each stage's time in a run, with a `basis` column that says how far to trust it, and leaves unknown times empty. The `mart_*` views (`009_marts.sql`) sit on top for analytics: cost per video minute, time per stage, failures and retries, and screen time per detected object. If pgvector becomes a limit, the same layout migrates to Qdrant by moving only `chunk_embeddings`.

## Scaling design

Scaling is by **consumer groups and partitions**: run more copies of a worker and Kafka spreads partitions across them.

- The slow stage is vision (one model call per keyframe), so `frame.extracted` and `frame.described` have 6 partitions, which caps parallel vision workers at 6. The other topics have 3.
- Workers are stateless and read inputs from object storage, so they can run on any machine.
- Local development runs the same code with one worker per stage on a single broker (replication factor 1).
- For a long video (for example a 2-hour talk), the first levers are fewer frames (a higher diff threshold or a lower sample rate) and a GPU, before adding more workers. Spark was evaluated and is **not** planned for now: the workload is a per-frame model call, which worker pods handle more simply. It can be revisited for very large batches.

## Local to cloud mapping

The local stack maps one-to-one onto cloud services, so the pipeline code should not change, only configuration (endpoints and credentials). On AWS, Kafka and Postgres first stay in Docker on the run's EC2 instance, because MSK and RDS bill every hour while idle; S3 is reached through the instance role when `S3_ENDPOINT` is empty. The per-platform plans and status are in [`clouds/README.md`](../clouds/README.md).

```mermaid
flowchart LR
    subgraph Local
        L1[Kafka in Docker]
        L2[RustFS S3]
        L3[Postgres + pgvector]
        L4[Workers on CPU]
    end
    subgraph AWS
        A1[Kafka in Docker on EC2<br/>MSK as alternative]
        A2[S3]
        A3[Postgres + pgvector on EC2<br/>RDS as alternative]
        A4[EC2 GPU g4dn.xlarge<br/>Deep Learning AMI]
    end
    subgraph Databricks
        D1[Unity Catalog Volumes]
        D2[Delta tables]
        D3[Vector Search]
        D4[Jobs / Model Serving]
    end
    L1 --> A1
    L2 --> A2
    L2 --> D1
    L3 --> A3
    L3 --> D2
    L3 --> D3
    L4 --> A4
    L4 --> D4
```
