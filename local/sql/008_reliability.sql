-- Failed frames and unsent events, so neither can silently stall a video.

-- A keyframe that failed for good keeps a placeholder row (no caption) with the reason. The builders can
-- then finish the video without it, as long as few frames failed (see db.is_complete). Describing the
-- frame later replaces the placeholder.
ALTER TABLE visual_segments ADD COLUMN IF NOT EXISTS error text;

-- The builders store their output, then send events. If sending fails in between, a retry sees unchanged
-- output; this table tells it that the events are still owed. The row is written in the same transaction
-- as the output. No row (output built before this table existed) means nothing is owed.
CREATE TABLE IF NOT EXISTS output_events (
    video_id        uuid NOT NULL REFERENCES videos (video_id) ON DELETE CASCADE,
    output          text NOT NULL,             -- 'chunks:<chunk_version>' or 'timeline'
    content_sha256  text NOT NULL,             -- which content the events announce
    published_at    timestamptz,               -- NULL while the events are owed
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (video_id, output)
);

-- Same view as in 003, with failed frames counted apart from described ones.
DROP VIEW IF EXISTS video_progress;
CREATE VIEW video_progress AS
SELECT v.video_id,
       v.title,
       v.duration_s,
       v.keyframe_count,
       (SELECT count(*) FROM visual_segments s WHERE s.video_id = v.video_id AND s.error IS NULL)     AS frames_described,
       (SELECT count(*) FROM visual_segments s WHERE s.video_id = v.video_id AND s.error IS NOT NULL) AS frames_failed,
       (SELECT count(*) FROM audio_segments a WHERE a.video_id = v.video_id)  AS audio_segments,
       (v.audio_segment_count IS NOT NULL)                                    AS audio_done,
       (SELECT count(*) FROM chunks c WHERE c.video_id = v.video_id)          AS chunks
FROM videos v;
