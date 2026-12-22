# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 08 Build marts
# MAGIC Analytics tables over the pipeline's Delta tables, for all videos. The counterpart of the views in
# MAGIC `local/sql/009_marts.sql`:
# MAGIC
# MAGIC | Table | One row per | Answers |
# MAGIC |---|---|---|
# MAGIC | `mart_video_processing` | video | How big is it, and how many compute seconds does a minute of it cost? |
# MAGIC | `mart_stage_performance` | stage, model and device | Which stage is slow, and on which device? |
# MAGIC | `mart_object_screen_time` | video and object label | What is on screen, and for how long? |
# MAGIC
# MAGIC There is no reliability mart here: the notebooks do not record failed attempts. Each run rebuilds the tables in
# MAGIC full. Needs notebooks 01 to 05 to have run for at least one video.

# COMMAND ----------

dbutils.widgets.text("catalog", "vidpipe", "Catalog name")
dbutils.widgets.text("schema", "vidpipe", "Schema name")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
assert catalog, "fill in the catalog widget at the top of the notebook"

t = lambda name: f"{catalog}.{schema}.{name}"
for name in ("videos", "visual_segments", "detected_objects", "audio_segments", "chunks", "stage_timings"):
    assert spark.catalog.tableExists(t(name)), f"no {name} table yet: run notebooks 01 to 05 first"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cost per video
# MAGIC `stage_seconds` adds the measured stages, so it is compute time without the pauses between notebooks. The local
# MAGIC `total_elapsed_s` is clock time from start to finish: do not compare the two directly, compare stage by stage.
# MAGIC A stage that was resumed has only its last part measured (see its note), which makes the cost too low.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {t('mart_video_processing')} AS
    WITH timing AS (
        SELECT video_id, sum(elapsed_s) AS stage_seconds,
               max(CASE WHEN note LIKE '%(resumed)%' THEN true ELSE false END) AS has_resumed_stage
        FROM {t('stage_timings')} GROUP BY video_id),
    audio AS (SELECT video_id, count(*) AS n FROM {t('audio_segments')} GROUP BY video_id),
    chunk AS (SELECT video_id, count(*) AS n FROM {t('chunks')} GROUP BY video_id)
    SELECT v.video_id, v.filename, v.duration_s, v.keyframe_count,
           v.keyframe_count / nullif(v.duration_s / 60, 0) AS keyframes_per_video_min,
           coalesce(audio.n, 0) AS audio_segments, coalesce(chunk.n, 0) AS chunks,
           timing.stage_seconds, timing.has_resumed_stage,
           timing.stage_seconds / nullif(v.duration_s / 60, 0) AS stage_seconds_per_video_min
    FROM {t('videos')} v
    LEFT JOIN timing ON timing.video_id = v.video_id
    LEFT JOIN audio ON audio.video_id = v.video_id
    LEFT JOIN chunk ON chunk.video_id = v.video_id""")
display(spark.table(t("mart_video_processing")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Time per stage
# MAGIC The device (cpu or cuda) is in the stage's note, so it is taken from there.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {t('mart_stage_performance')} AS
    SELECT s.stage, s.model, nullif(regexp_extract(s.note, 'device ([a-z]+)', 1), '') AS device,
           count(*) AS videos, avg(s.elapsed_s) AS avg_elapsed_s,
           sum(s.elapsed_s) / nullif(sum(v.duration_s) / 60, 0) AS elapsed_s_per_video_min
    FROM {t('stage_timings')} s JOIN {t('videos')} v ON v.video_id = s.video_id
    GROUP BY 1, 2, 3""")
display(spark.sql(f"SELECT * FROM {t('mart_stage_performance')} ORDER BY elapsed_s_per_video_min DESC"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objects on screen
# MAGIC A keyframe lasts until the next one, and counts once per label however many of the object it shows.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {t('mart_object_screen_time')} AS
    WITH segment AS (
        SELECT s.video_id, s.frame_idx, s.start_s, v.duration_s,
               coalesce(lead(s.start_s) OVER (PARTITION BY s.video_id ORDER BY s.frame_idx), v.duration_s) AS end_s
        FROM {t('visual_segments')} s JOIN {t('videos')} v ON v.video_id = s.video_id),
    label AS (SELECT DISTINCT video_id, frame_idx, lower(label) AS label FROM {t('detected_objects')})
    SELECT g.video_id, l.label, count(*) AS keyframes, min(g.start_s) AS first_seen_s,
           sum(g.end_s - g.start_s) AS screen_time_s,
           sum(g.end_s - g.start_s) / nullif(max(g.duration_s), 0) AS share_of_video
    FROM label l JOIN segment g ON g.video_id = l.video_id AND g.frame_idx = l.frame_idx
    GROUP BY g.video_id, l.label""")
display(spark.sql(f"SELECT * FROM {t('mart_object_screen_time')} ORDER BY video_id, screen_time_s DESC"))
