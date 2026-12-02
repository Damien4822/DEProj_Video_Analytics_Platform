"""Stage timings for the Databricks notebooks, in a `stage_timings` Delta table.

The local pipeline gets its timings from processing_runs (see run_report.py). The notebooks have no such
table, so each one records its own start and finish here. Columns match the local stage_timings table
where they can, minus run_id (a notebook run has none): a stage has one row per video and model, and a
re-run replaces it. Nothing is estimated: `basis` is always 'tracked' because both times were measured.
"""
from datetime import datetime, timezone


def now():
    return datetime.now(timezone.utc)


def record_stage(spark, table, video_id, stage, started_at, finished_at, *, model="", status="succeeded", note=None):
    """Replace this video's row for the stage (and model) with the times just measured."""
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

    schema = StructType([
        StructField("video_id", StringType()), StructField("stage", StringType()),
        StructField("model", StringType()), StructField("basis", StringType()),
        StructField("status", StringType()), StructField("started_at", TimestampType()),
        StructField("finished_at", TimestampType()), StructField("elapsed_s", DoubleType()),
        StructField("note", StringType()), StructField("recorded_at", TimestampType()),
    ])
    row = (video_id, stage, model, "tracked", status, started_at, finished_at,
           (finished_at - started_at).total_seconds(), note, now())
    if spark.catalog.tableExists(table):
        spark.sql(f"DELETE FROM {table} WHERE video_id = '{video_id}' AND stage = '{stage}' AND model = '{model}'")
    spark.createDataFrame([row], schema).write.mode("append").saveAsTable(table)
