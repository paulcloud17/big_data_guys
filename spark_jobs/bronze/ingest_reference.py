"""Bronze ingestion for full-load reference datasets: `projects` and `survey_questions`.

Reads raw full-load reference files with explicit schemas, preserves raw values
without lossy transformations, appends standardized metadata (`_batch_date`,
`_ingested_at`, `_source_file`), and overwrites `bronze/projects` and
`bronze/survey_questions` idempotently.

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.1, 3.3, 4.2.A) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

PROJECTS_RAW_SCHEMA = StructType(
    [
        StructField("project_id", StringType(), nullable=True),
        StructField("client_id", StringType(), nullable=True),
        StructField("budget_eur", DoubleType(), nullable=True),
        StructField("status", StringType(), nullable=True),
    ]
)

SURVEY_QUESTIONS_RAW_SCHEMA = StructType(
    [
        StructField("question_id", StringType(), nullable=True),
        StructField("dimension", StringType(), nullable=True),
        StructField("scale_min", IntegerType(), nullable=True),
        StructField("scale_max", IntegerType(), nullable=True),
        StructField("prompt_text", StringType(), nullable=True),
    ]
)


def ingest_projects(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> DataFrame:
    """Read raw `projects.csv` and overwrite `bronze/projects` (full load -> idempotent)."""
    source_path = join_path(get_landing_root(landing_root), "projects", "projects.csv")
    target_path = join_path(get_lakehouse_root(lakehouse_root), "bronze", "projects")

    bronze_df = (
        spark.read.option("header", "true")
        .schema(PROJECTS_RAW_SCHEMA)
        .csv(source_path)
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    bronze_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        target_path
    )
    return bronze_df


def ingest_survey_questions(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> DataFrame:
    """Read raw `survey_questions.json` and overwrite `bronze/survey_questions` idempotently."""
    source_path = join_path(
        get_landing_root(landing_root), "survey_questions", "survey_questions.json"
    )
    target_path = join_path(get_lakehouse_root(lakehouse_root), "bronze", "survey_questions")

    bronze_df = (
        spark.read.option("multiLine", "true")
        .schema(SURVEY_QUESTIONS_RAW_SCHEMA)
        .json(source_path)
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    bronze_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        target_path
    )
    return bronze_df


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Ingest `projects` and `survey_questions` for `batch_date`."""
    projects_df = ingest_projects(spark, batch_date, landing_root, lakehouse_root)
    survey_questions_df = ingest_survey_questions(spark, batch_date, landing_root, lakehouse_root)
    return projects_df, survey_questions_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest reference datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-reference")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
