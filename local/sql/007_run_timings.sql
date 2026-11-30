-- Timing of each stage of a run, as far as it is known. Written by scripts/run_report.py from what
-- the pipeline already stores, so a past run can be recorded too. `basis` says how far to trust a row:
--   tracked      start and finish were both recorded in processing_runs
--   finish_only  only the finish is known
--   window       derived from other stages' times; includes waiting, so it is not processing time
--   unavailable  nothing usable was stored
-- Unknown values stay NULL; they are never estimated.

CREATE TABLE IF NOT EXISTS stage_timings (
    video_id     uuid NOT NULL REFERENCES videos (video_id) ON DELETE CASCADE,
    run_id       uuid NOT NULL,
    stage        text NOT NULL,
    model        text NOT NULL DEFAULT '',      -- set for stages timed per model (embed)
    basis        text NOT NULL CHECK (basis IN ('tracked', 'finish_only', 'window', 'unavailable')),
    status       text,                          -- processing_runs status, when there is one
    started_at   timestamptz,
    finished_at  timestamptz,
    elapsed_s    double precision CHECK (elapsed_s IS NULL OR elapsed_s >= 0),
    note         text,
    recorded_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (video_id, run_id, stage, model)
);
