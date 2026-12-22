-- Analytics views over the pipeline's tables: processing cost, reliability and content.
-- Timings come from stage_timings, so a run appears there only after scripts/run_report.py.

-- One row per video: size, output and the clock time of its latest reported run.
DROP VIEW IF EXISTS mart_video_processing;
CREATE VIEW mart_video_processing AS
SELECT v.video_id,
       v.title,
       v.duration_s,
       v.keyframe_count,
       v.keyframe_count / NULLIF(v.duration_s / 60, 0)  AS keyframes_per_video_min,
       (SELECT count(*) FROM visual_segments s WHERE s.video_id = v.video_id AND s.error IS NOT NULL) AS frames_failed,
       v.audio_segment_count,
       (SELECT count(*) FROM chunks c WHERE c.video_id = v.video_id) AS chunks,
       t.run_id                                         AS latest_run_id,
       t.elapsed_s                                      AS total_elapsed_s,
       t.elapsed_s / NULLIF(v.duration_s / 60, 0)       AS elapsed_s_per_video_min
FROM videos v
LEFT JOIN LATERAL (
    SELECT run_id, elapsed_s FROM stage_timings st
    WHERE st.video_id = v.video_id AND st.stage = 'total' AND st.elapsed_s IS NOT NULL
    ORDER BY st.finished_at DESC LIMIT 1
) t ON true;

-- Clock time per stage and model. `basis` is kept apart: a 'window' includes waiting, 'tracked' does not.
DROP VIEW IF EXISTS mart_stage_performance;
CREATE VIEW mart_stage_performance AS
SELECT st.stage,
       st.model,
       st.basis,
       count(*)                                                        AS runs,
       avg(st.elapsed_s)                                               AS avg_elapsed_s,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY st.elapsed_s)       AS median_elapsed_s,
       sum(st.elapsed_s) / NULLIF(sum(v.duration_s) / 60, 0)           AS elapsed_s_per_video_min
FROM stage_timings st
JOIN videos v USING (video_id)
WHERE st.elapsed_s IS NOT NULL
GROUP BY st.stage, st.model, st.basis;

-- Failures and retries per stage. Per-frame and per-chunk stages (vision, embed) record only their
-- failures, and the builders record no retries, so a failure rate exists only for the stages below.
DROP VIEW IF EXISTS mart_stage_reliability;
CREATE VIEW mart_stage_reliability AS
SELECT stage,
       count(*)                                    AS runs_recorded,
       count(*) FILTER (WHERE status = 'failed')   AS runs_failed,
       count(*) FILTER (WHERE attempts > 1)        AS runs_retried,
       CASE WHEN stage IN ('download', 'audio', 'frames', 'summary')
            THEN count(*) FILTER (WHERE status = 'failed')::double precision / count(*) END AS failure_rate
FROM processing_runs
GROUP BY stage;

-- How long each detected object is on screen. A frame counts once per label, however many it shows.
DROP VIEW IF EXISTS mart_object_screen_time;
CREATE VIEW mart_object_screen_time AS
SELECT s.video_id,
       o.label,
       count(*)                                                          AS keyframes,
       min(s.start_s)                                                    AS first_seen_s,
       sum(s.end_s - s.start_s)                                          AS screen_time_s,
       sum(s.end_s - s.start_s) / NULLIF(max(v.duration_s), 0)           AS share_of_video
FROM (SELECT DISTINCT video_id, frame_idx, lower(label) AS label FROM detected_objects) o
JOIN visual_segments_timed s USING (video_id, frame_idx)
JOIN videos v USING (video_id)
GROUP BY s.video_id, o.label;
