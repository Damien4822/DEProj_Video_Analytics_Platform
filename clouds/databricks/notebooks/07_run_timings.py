# Databricks notebook source
# MAGIC %md
# MAGIC # 07 Run timings
# MAGIC Shows the `stage_timings` Delta table for one video: the Databricks counterpart of the **Timings** table in the
# MAGIC local run record. Notebooks 01 to 05 each write their own row when they finish, so the table fills in as you go.
# MAGIC Read-only: this notebook writes nothing.
# MAGIC
# MAGIC Every row is `tracked` (start and finish measured by the notebook). Unlike the local record there is no
# MAGIC `run_id`, so a re-run of a stage replaces that stage's row. A stage that had nothing left to do (resumed and
# MAGIC already finished) leaves the earlier row alone. Total is the first start to the last finish: it includes the
# MAGIC time you spent between notebooks, so it is not compute time.

# COMMAND ----------

dbutils.widgets.text("catalog", "vidpipe", "Catalog name")
dbutils.widgets.text("schema", "vidpipe", "Schema name")
dbutils.widgets.text("filename", "", "Video file name (required)")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
filename = dbutils.widgets.get("filename").strip()
assert catalog, "fill in the catalog widget at the top of the notebook"
assert filename, "fill in the filename widget: the video to report on"

t = lambda name: f"{catalog}.{schema}.{name}"
assert spark.catalog.tableExists(t("stage_timings")), "no stage_timings table yet: run notebooks 01 to 05 first"

videos = spark.table(t("videos")).where(f"filename = '{filename}'").collect()
assert videos, f"{filename!r} is not in the videos table; run notebook 01 on it first"
video_id = videos[0].video_id

# COMMAND ----------

display(spark.sql(f"""
    SELECT stage, model, basis, started_at, finished_at,
           round(elapsed_s, 1) AS elapsed_s,
           concat(floor(elapsed_s / 3600), ' h ', floor((elapsed_s % 3600) / 60), ' min ', floor(elapsed_s % 60), ' s') AS elapsed,
           note
    FROM {t('stage_timings')} WHERE video_id = '{video_id}'
    ORDER BY started_at"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT min(started_at) AS first_start, max(finished_at) AS last_finish,
           round(sum(elapsed_s), 1) AS sum_of_stage_seconds,
           round(unix_timestamp(max(finished_at)) - unix_timestamp(min(started_at)), 1) AS total_window_seconds
    FROM {t('stage_timings')} WHERE video_id = '{video_id}'"""))
