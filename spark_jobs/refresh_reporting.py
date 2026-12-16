"""Last DAG task: publish `dq/dq_daily_row_counts` for the Pipeline & DQ Health view.

The dashboard may read only Gold and DQ tables, yet it has to show ingested vs. quarantined
rows per day. This job pre-computes those numbers, one row per (batch_date, table_name).
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.framework import DQCheckResult
from dq.gate import run_from_command_line
from spark_jobs.common.batch_date import validate_batch_date
from spark_jobs.common.delta_io import replace_batch_partition
from spark_jobs.common.spark_session import get_lakehouse_root, join_path

# Bronze table, Silver table, quarantine table
DAILY_TABLES = (
    ("timesheets", "silver_timesheets", "timesheets"),
    ("invoices", "silver_invoices", "invoices"),
    ("expenses", "silver_expenses", "expenses"),
    ("crm_events", "silver_crm_events", "crm_events"),
    ("employee_surveys", "silver_survey_responses", "survey_responses"),
)
SCHEMA = (
    "batch_date DATE, table_name STRING, ingested_rows LONG, silver_rows LONG, "
    "quarantined_rows LONG, duplicates_removed LONG"
)


def build_row_counts(spark: SparkSession, batch_date: str, lakehouse_root: str) -> DataFrame:
    def count(zone: str, table: str) -> int:
        df = spark.read.format("delta").load(join_path(lakehouse_root, zone, table))
        return df.filter(F.col("_batch_date") == F.to_date(F.lit(batch_date))).count()

    rows = []
    for bronze, silver, quarantine in DAILY_TABLES:
        ingested = count("bronze", bronze)
        valid = count("silver", silver)
        rejected = count("silver_quarantine", quarantine)
        rows.append(
            (
                date.fromisoformat(batch_date),
                bronze,
                ingested,
                valid,
                rejected,
                ingested - valid - rejected,
            )
        )
    return spark.createDataFrame(rows, SCHEMA)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> list[DQCheckResult]:
    """`run_id` is accepted for the shared job contract; this job runs no checks."""
    validate_batch_date(batch_date)
    root = get_lakehouse_root(lakehouse_root)
    counts = build_row_counts(spark, batch_date, root)
    replace_batch_partition(
        counts, join_path(root, "dq", "dq_daily_row_counts"), batch_date, "batch_date"
    )
    counts.show(truncate=False)
    return []


if __name__ == "__main__":
    run_from_command_line(run, "refresh-reporting")
