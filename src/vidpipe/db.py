"""Postgres access. Every write is an upsert or a replace inside one transaction, so a
redelivered Kafka message cannot create duplicates."""
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row

from vidpipe.config import cfg


@contextmanager
def connect():
    """Connection that commits on success and rolls back on error."""
    with psycopg.connect(cfg.postgres_dsn, row_factory=dict_row) as conn:
        yield conn


def upsert_video(conn, video_id, *, source_url=None, title=None, storage_uri=None,
                 filename=None, duration_s=None, language=None, keyframe_count=None,
                 audio_segment_count=None):
    """Insert or update a video. Fields passed as None keep their stored value."""
    conn.execute(
        """
        INSERT INTO videos (video_id, source_url, title, storage_uri, filename, duration_s, language,
                            keyframe_count, audio_segment_count)
        VALUES (%(video_id)s, %(source_url)s, %(title)s, %(storage_uri)s, %(filename)s,
                %(duration_s)s, %(language)s, %(keyframe_count)s,
                %(audio_segment_count)s)
        ON CONFLICT (video_id) DO UPDATE SET
            source_url  = COALESCE(EXCLUDED.source_url,  videos.source_url),
            title       = COALESCE(EXCLUDED.title,       videos.title),
            storage_uri = COALESCE(EXCLUDED.storage_uri, videos.storage_uri),
            filename    = COALESCE(EXCLUDED.filename,    videos.filename),
            duration_s  = COALESCE(EXCLUDED.duration_s,  videos.duration_s),
            language    = COALESCE(EXCLUDED.language,    videos.language),
            keyframe_count = COALESCE(EXCLUDED.keyframe_count, videos.keyframe_count),
            audio_segment_count = COALESCE(EXCLUDED.audio_segment_count, videos.audio_segment_count),
            updated_at  = now()
        """,
        dict(video_id=video_id, source_url=source_url, title=title, storage_uri=storage_uri,
             filename=filename, duration_s=duration_s, language=language,
             keyframe_count=keyframe_count, audio_segment_count=audio_segment_count),
    )


def get_video(conn, video_id):
    return conn.execute("SELECT * FROM videos WHERE video_id = %s", (video_id,)).fetchone()


def record_stage(conn, run_id, video_id, stage, status, error=None):
    """Track one stage of one run: started, succeeded or failed."""
    conn.execute(
        "INSERT INTO videos (video_id) VALUES (%s) ON CONFLICT (video_id) DO NOTHING",
        (video_id,),
    )
    conn.execute(
        """
        INSERT INTO processing_runs (run_id, video_id, stage, status, attempts, error, finished_at)
        VALUES (%(run_id)s, %(video_id)s, %(stage)s, %(status)s,
                CASE WHEN %(status)s = 'started' THEN 1 ELSE 0 END, %(error)s,
                CASE WHEN %(status)s = 'started' THEN NULL ELSE now() END)
        ON CONFLICT (run_id, stage) DO UPDATE SET
            status      = EXCLUDED.status,
            attempts    = processing_runs.attempts + CASE WHEN EXCLUDED.status = 'started' THEN 1 ELSE 0 END,
            error       = EXCLUDED.error,
            finished_at = EXCLUDED.finished_at
        """,
        dict(run_id=run_id, video_id=video_id, stage=stage, status=status, error=error),
    )


def replace_audio_segments(conn, video_id, segments, model):
    """Replace all audio segments of a video in one transaction (idempotent)."""
    conn.execute("DELETE FROM audio_segments WHERE video_id = %s", (video_id,))
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO audio_segments (video_id, segment_idx, start_s, end_s, text, model)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            [(video_id, s["segment_idx"], s["start_s"], s["end_s"], s["text"], model)
             for s in segments],
        )


def replace_visual_frame(conn, video_id, frame_idx, start_s, frame_uri, caption, model,
                         objects, ocr_items):
    """Replace one keyframe's description (segment, objects, OCR) in one transaction.
    The primary key is (video_id, frame_idx), so reprocessing a frame overwrites it."""
    conn.execute(
        "DELETE FROM visual_segments WHERE video_id = %s AND frame_idx = %s",
        (video_id, frame_idx),            # child rows go with it (ON DELETE CASCADE)
    )
    conn.execute(
        """
        INSERT INTO visual_segments (video_id, frame_idx, start_s, frame_uri, caption, model)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (video_id, frame_idx, start_s, frame_uri, caption, model),
    )
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO detected_objects (video_id, frame_idx, obj_idx, label, x1, y1, x2, y2)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [(video_id, frame_idx, i, o["label"], *o["bbox"]) for i, o in enumerate(objects)],
        )
        cur.executemany(
            """
            INSERT INTO ocr_items (video_id, frame_idx, item_idx, text, score, x1, y1, x2, y2)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [(video_id, frame_idx, i, o["text"], o.get("score"), *o["bbox"])
             for i, o in enumerate(ocr_items)],
        )


def set_keyframes(conn, video_id, frames):
    """Register a video's keyframes, given as (frame_idx, start_s) pairs.

    Descriptions of frames that are not in this set are deleted: after a re-run with another
    threshold or sample rate they would otherwise count towards completion and mix with the new ones."""
    upsert_video(conn, video_id, keyframe_count=len(frames))
    conn.execute(
        """
        DELETE FROM visual_segments s
        WHERE s.video_id = %s AND NOT EXISTS (
            SELECT 1 FROM unnest(%s::int[], %s::float8[]) AS k(frame_idx, start_s)
            WHERE k.frame_idx = s.frame_idx AND k.start_s = s.start_s)
        """,
        (video_id, [idx for idx, _ in frames], [start_s for _, start_s in frames]),
    )


def is_current_frame_set(conn, video_id, frame_count):
    """False when the video's keyframes were extracted again, with another count, since this message was sent.

    Holds a share lock on the video row until the transaction ends, so set_keyframes cannot run
    between this check and the caller's write. Vision workers do not block each other."""
    row = conn.execute("SELECT keyframe_count FROM videos WHERE video_id = %s FOR SHARE",
                       (video_id,)).fetchone()
    return bool(row) and row["keyframe_count"] == frame_count


def record_frame_failure(conn, video_id, frame_idx, start_s, frame_uri, model, error):
    """Placeholder for a frame that failed for good. An existing description is kept."""
    conn.execute(
        """
        INSERT INTO visual_segments (video_id, frame_idx, start_s, frame_uri, model, error)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (video_id, frame_idx) DO NOTHING
        """,
        (video_id, frame_idx, start_s, frame_uri, model, error),
    )


def owe_events(conn, video_id, output, content_sha256):
    """Note, in the transaction that stores an output, that its events still have to be sent."""
    conn.execute(
        """
        INSERT INTO output_events (video_id, output, content_sha256)
        VALUES (%s, %s, %s)
        ON CONFLICT (video_id, output) DO UPDATE SET
            content_sha256 = EXCLUDED.content_sha256,
            published_at   = NULL,
            updated_at     = now()
        """,
        (video_id, output, content_sha256),
    )


def events_owed(conn, video_id, output):
    return conn.execute(
        "SELECT 1 FROM output_events WHERE video_id = %s AND output = %s AND published_at IS NULL",
        (video_id, output),
    ).fetchone() is not None


def mark_events_sent(conn, video_id, output, content_sha256):
    """Settle the events of this content. If the output was rebuilt meanwhile, the newer events stay owed."""
    conn.execute(
        """
        UPDATE output_events SET published_at = now(), updated_at = now()
        WHERE video_id = %s AND output = %s AND content_sha256 = %s
        """,
        (video_id, output, content_sha256),
    )


def lock_video(conn, video_id):
    """Serialise work on one video until the transaction ends (e.g. two chunk builders racing)."""
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (video_id,))


def get_progress(conn, video_id):
    """What has been stored so far for a video. Used to decide whether it is complete."""
    return conn.execute(
        """
        SELECT v.video_id, v.duration_s, v.keyframe_count, v.audio_segment_count,
               (SELECT count(*) FROM visual_segments s
                WHERE s.video_id = v.video_id AND s.error IS NULL) AS frames_described,
               (SELECT count(*) FROM visual_segments s
                WHERE s.video_id = v.video_id AND s.error IS NOT NULL) AS frames_failed
        FROM videos v WHERE v.video_id = %s
        """,
        (video_id,),
    ).fetchone()


def is_complete(progress):
    """Audio finished, keyframes extracted, and every keyframe described or failed for good.

    A few failed frames do not hold the video back, but more than cfg.max_failed_frame_ratio of them do
    (one is always tolerated): then something is wrong with the stage, not with a frame.
    progress is a get_progress() row. Both builders (chunks, timeline) use this check."""
    if not (progress
            and progress["duration_s"] is not None
            and progress["audio_segment_count"] is not None
            and progress["keyframe_count"] is not None):
        return False
    total, described, failed = (progress[k] for k in ("keyframe_count", "frames_described", "frames_failed"))
    if described + failed < total:
        return False
    return failed == 0 or (described > 0 and failed <= max(1, total * cfg.max_failed_frame_ratio))


def load_timeline(conn, video_id):
    """Audio segments and visual segments (with derived end times and OCR text) in time order."""
    audio = conn.execute(
        "SELECT start_s, end_s, text FROM audio_segments WHERE video_id = %s ORDER BY start_s",
        (video_id,),
    ).fetchall()
    visual = conn.execute(
        """
        SELECT t.frame_idx, t.start_s, t.end_s, t.caption,
               COALESCE(array_agg(o.text ORDER BY o.item_idx) FILTER (WHERE o.text IS NOT NULL),
                        '{}') AS ocr
        FROM visual_segments_timed t
        LEFT JOIN ocr_items o ON o.video_id = t.video_id AND o.frame_idx = t.frame_idx
        WHERE t.video_id = %s
        GROUP BY t.frame_idx, t.start_s, t.end_s, t.caption
        ORDER BY t.frame_idx
        """,
        (video_id,),
    ).fetchall()
    return audio, visual


def replace_chunks(conn, video_id, chunk_version, chunks):
    """Store the chunks of one (video, chunk_version). Returns False if nothing changed.

    The comparison makes rebuilding idempotent: a second builder that sees identical output
    writes nothing and the caller emits no events, so downstream work is not repeated.
    """
    existing = {
        (str(r["chunk_id"]), r["text"], round(r["end_s"], 3))
        for r in conn.execute(
            "SELECT chunk_id, text, end_s FROM chunks WHERE video_id = %s AND chunk_version = %s",
            (video_id, chunk_version),
        ).fetchall()
    }
    wanted = {(c["chunk_id"], c["text"], round(c["end_s"], 3)) for c in chunks}
    if existing == wanted:
        return False

    conn.execute("DELETE FROM chunks WHERE video_id = %s AND chunk_version = %s",
                 (video_id, chunk_version))
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO chunks (chunk_id, video_id, chunk_version, chunk_idx, start_s, end_s,
                                speech, scene, on_screen, text)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [(c["chunk_id"], video_id, chunk_version, c["chunk_idx"], c["start_s"], c["end_s"],
              c["speech"], c["scene"], c["on_screen"], c["text"]) for c in chunks],
        )
    return True


def vector_literal(values):
    """A pgvector text literal such as '[0.1,0.2]', cast with ::vector in the SQL (no driver adapter needed)."""
    return "[" + ",".join(format(float(v), ".8g") for v in values) + "]"


def get_chunk(conn, chunk_id):
    return conn.execute(
        "SELECT chunk_id, video_id, chunk_idx, text FROM chunks WHERE chunk_id = %s", (chunk_id,),
    ).fetchone()


def get_embedding_dim(conn, chunk_id, model):
    """Size of the stored vector, or None when the chunk has no embedding from this model."""
    row = conn.execute(
        "SELECT dim FROM chunk_embeddings WHERE chunk_id = %s AND model = %s", (chunk_id, model),
    ).fetchone()
    return row["dim"] if row else None


def upsert_embedding(conn, chunk_id, model, embedding):
    """Store one chunk's vector for one model. Re-embedding the same chunk overwrites it."""
    conn.execute(
        """
        INSERT INTO chunk_embeddings (chunk_id, model, dim, embedding)
        VALUES (%s, %s, %s, %s::vector)
        ON CONFLICT (chunk_id, model) DO UPDATE SET
            dim        = EXCLUDED.dim,
            embedding  = EXCLUDED.embedding,
            created_at = now()
        """,
        (chunk_id, model, len(embedding), vector_literal(embedding)),
    )


def search_chunks(conn, query_embedding, model, *, limit=5, video_id=None):
    """Nearest chunks by cosine similarity, best first, each with a score in [-1, 1].

    The query vector must come from the same model. The cast and the model filter match the
    HNSW index in 006_embeddings.sql, so the index is used when it exists.
    """
    dim = int(len(query_embedding))   # a cast needs a literal size, not a bind parameter
    params = {"q": vector_literal(query_embedding), "model": model, "limit": limit}
    video_filter = ""
    if video_id:
        video_filter = "AND c.video_id = %(video)s"
        params["video"] = video_id
    return conn.execute(
        f"""
        SELECT c.video_id, v.title, c.chunk_idx, c.start_s, c.end_s, c.text,
               1 - (e.embedding::vector({dim}) <=> %(q)s::vector({dim})) AS score
        FROM chunk_embeddings e
        JOIN chunks c ON c.chunk_id = e.chunk_id
        JOIN videos v ON v.video_id = c.video_id
        WHERE e.model = %(model)s AND e.dim = {dim} {video_filter}
        ORDER BY e.embedding::vector({dim}) <=> %(q)s::vector({dim})
        LIMIT %(limit)s
        """,
        params,
    ).fetchall()


def load_transcript_data(conn, video_id):
    """Everything the transcript document needs: (video row, audio segments, visual segments).

    Visual segments carry their derived end time, their objects and their OCR items."""
    video = get_video(conn, video_id)
    audio = conn.execute(
        "SELECT segment_idx, start_s, end_s, text FROM audio_segments "
        "WHERE video_id = %s ORDER BY segment_idx",
        (video_id,),
    ).fetchall()
    visual = conn.execute(
        """
        SELECT t.frame_idx, t.start_s, t.end_s, t.caption,
               COALESCE((SELECT json_agg(json_build_object(
                             'label', o.label, 'bbox', json_build_array(o.x1, o.y1, o.x2, o.y2))
                             ORDER BY o.obj_idx)
                         FROM detected_objects o
                         WHERE o.video_id = t.video_id AND o.frame_idx = t.frame_idx),
                        '[]'::json) AS objects,
               COALESCE((SELECT json_agg(json_build_object(
                             'text', r.text, 'score', r.score,
                             'bbox', json_build_array(r.x1, r.y1, r.x2, r.y2))
                             ORDER BY r.item_idx)
                         FROM ocr_items r
                         WHERE r.video_id = t.video_id AND r.frame_idx = t.frame_idx),
                        '[]'::json) AS ocr
        FROM visual_segments_timed t
        WHERE t.video_id = %s
        ORDER BY t.frame_idx
        """,
        (video_id,),
    ).fetchall()
    return video, audio, visual


def get_summary(conn, video_id):
    return conn.execute("SELECT * FROM video_summaries WHERE video_id = %s", (video_id,)).fetchone()


def upsert_summary(conn, video_id, summary, model, source_sha256):
    conn.execute(
        """
        INSERT INTO video_summaries (video_id, summary, model, source_sha256)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (video_id) DO UPDATE SET
            summary        = EXCLUDED.summary,
            model          = EXCLUDED.model,
            source_sha256  = EXCLUDED.source_sha256,
            updated_at     = now()
        """,
        (video_id, summary, model, source_sha256),
    )


def get_timeline(conn, video_id):
    return conn.execute("SELECT * FROM video_timelines WHERE video_id = %s", (video_id,)).fetchone()


def upsert_timeline(conn, video_id, timeline_uri, content_sha256, audio_count, visual_count):
    conn.execute(
        """
        INSERT INTO video_timelines (video_id, timeline_uri, content_sha256,
                                     audio_segment_count, visual_segment_count)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (video_id) DO UPDATE SET
            timeline_uri         = EXCLUDED.timeline_uri,
            content_sha256       = EXCLUDED.content_sha256,
            audio_segment_count  = EXCLUDED.audio_segment_count,
            visual_segment_count = EXCLUDED.visual_segment_count,
            updated_at           = now()
        """,
        (video_id, timeline_uri, content_sha256, audio_count, visual_count),
    )


def get_runs(conn, video_id):
    """All processing_runs rows of a video, oldest first."""
    return conn.execute(
        "SELECT run_id::text AS run_id, stage, status, attempts, error, started_at, finished_at "
        "FROM processing_runs WHERE video_id = %s ORDER BY started_at",
        (video_id,),
    ).fetchall()


def get_run_facts(conn, video_id):
    """What is stored for a video, as vidpipe.run_report expects it. None for an unknown video."""
    facts = conn.execute(
        """
        SELECT v.title, v.duration_s, v.keyframe_count, v.audio_segment_count AS audio_expected,
               (SELECT count(*) FROM visual_segments s
                WHERE s.video_id = v.video_id AND s.error IS NULL) AS frames_described,
               (SELECT count(*) FROM visual_segments s
                WHERE s.video_id = v.video_id AND s.error IS NOT NULL) AS frames_failed,
               (SELECT count(*) FROM audio_segments a WHERE a.video_id = v.video_id) AS audio_segments,
               (SELECT count(*) FROM chunks c WHERE c.video_id = v.video_id) AS chunks,
               EXISTS (SELECT 1 FROM video_timelines t WHERE t.video_id = v.video_id) AS has_timeline,
               (SELECT m.model FROM video_summaries m WHERE m.video_id = v.video_id) AS summary_model
        FROM videos v WHERE v.video_id = %s
        """,
        (video_id,),
    ).fetchone()
    if facts is None:
        return None
    facts["embeddings"] = conn.execute(
        """
        SELECT e.model, count(*) AS count, max(e.created_at) AS last_created_at
        FROM chunk_embeddings e JOIN chunks c USING (chunk_id)
        WHERE c.video_id = %s GROUP BY e.model ORDER BY e.model
        """,
        (video_id,),
    ).fetchall()
    return facts


def save_stage_timings(conn, video_id, run_id, timings):
    """Upsert one run's timings. A stored time is not replaced by 'unavailable' (for example when
    the report is made again after the data it came from was replaced)."""
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO stage_timings (video_id, run_id, stage, model, basis, status,
                                       started_at, finished_at, elapsed_s, note)
            VALUES (%(video_id)s, %(run_id)s, %(stage)s, %(model)s, %(basis)s, %(status)s,
                    %(started_at)s, %(finished_at)s, %(elapsed_s)s, %(note)s)
            ON CONFLICT (video_id, run_id, stage, model) DO UPDATE SET
                basis       = EXCLUDED.basis,
                status      = EXCLUDED.status,
                started_at  = EXCLUDED.started_at,
                finished_at = EXCLUDED.finished_at,
                elapsed_s   = EXCLUDED.elapsed_s,
                note        = EXCLUDED.note,
                recorded_at = now()
            WHERE EXCLUDED.basis <> 'unavailable' OR stage_timings.basis = 'unavailable'
            """,
            [dict(t, video_id=video_id, run_id=run_id) for t in timings],
        )

