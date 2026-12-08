"""Load daily CRM events and intermittent employee surveys into Bronze Delta tables."""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

# Keep payload as JSON text: event types may contain different, nested keys.
CRM_SCHEMA = (
    "event_id STRING, client_id STRING, event_type STRING, timestamp STRING, payload STRING"
)
SURVEY_SCHEMA = (
    "survey_id STRING, emp_id STRING, submitted_at STRING, enps_score INT, overall_comment STRING, "
    "answers ARRAY<STRUCT<question_id: STRING, dimension: STRING, "
    "numeric_score: INT, written_answer: STRING>>"
)


# Published development pulse windows. Files on other dates are still ingested.
PULSE_WINDOWS = (
    (date(2026, 1, 9), date(2026, 1, 16)),
    (date(2026, 2, 20), date(2026, 2, 27)),
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    """Replace the requested date in each table, including an empty non-pulse survey day."""
    day = date.fromisoformat(batch_date)
    landing = get_landing_root(landing_root)
    bronze = join_path(get_lakehouse_root(lakehouse_root), "bronze")
    survey_source = join_path(landing, "employee_surveys", f"date={day}", "part-000.jsonl")
    path = spark._jvm.org.apache.hadoop.fs.Path(survey_source)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    has_survey = filesystem.exists(path)
    if not has_survey and any(start <= day <= end for start, end in PULSE_WINDOWS):
        raise FileNotFoundError(f"Missing scheduled survey file: {survey_source}")

    for dataset, schema in (("crm_events", CRM_SCHEMA), ("employee_surveys", SURVEY_SCHEMA)):
        source = join_path(landing, dataset, f"date={day}", "part-000.jsonl")
        if dataset == "employee_surveys" and not has_survey:
            rows = spark.createDataFrame([], schema)
        else:
            rows = spark.read.schema(schema).option("mode", "FAILFAST").json(source)
        batch = (
            rows.withColumn("_batch_date", F.lit(day))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.input_file_name())
        )
        (
            batch.write.format("delta")
            .partitionBy("_batch_date")
            .mode("overwrite")
            .option("replaceWhere", f"_batch_date = DATE '{day}'")
            .save(join_path(bronze, dataset))
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest CRM & Survey datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-crm-surveys")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
