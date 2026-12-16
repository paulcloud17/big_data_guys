"""Bronze DQ gate: is the daily delivery complete before Silver starts?"""

from __future__ import annotations

from pyspark.sql import SparkSession

from dq.checks import check_non_empty_partition
from dq.framework import DQCheckResult, check_not_null
from dq.gate import Gate, run_from_command_line

FULL_LOAD_TABLES = ("clients", "projects", "survey_questions")
DAILY_TABLES = ("employees", "timesheets", "invoices", "expenses", "crm_events")
METADATA_COLUMNS = ("_batch_date", "_ingested_at", "_source_file")


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> list[DQCheckResult]:
    gate = Gate(spark, "bronze", batch_date, lakehouse_root, run_id)

    for name in FULL_LOAD_TABLES:
        df = gate.table("bronze", name)
        gate.check(check_non_empty_partition, df, table=name)
        for column in METADATA_COLUMNS:
            gate.check(check_not_null, df, column, table=name)

    for name in (*DAILY_TABLES, "fx_rates", "employee_surveys"):
        # Bronze FX creates its table on the first weekday, so it may not exist yet on a weekend.
        if name == "fx_rates" and not gate.exists("bronze", name):
            df = spark.createDataFrame(
                [], "_batch_date DATE, _ingested_at TIMESTAMP, _source_file STRING"
            )
        else:
            df = gate.day("bronze", name)
        # Surveys arrive only during pulse waves; Bronze itself fails on a missing wave file.
        if name != "employee_surveys":
            gate.check(
                check_non_empty_partition,
                df,
                table=name,
                allow_weekends_empty=name == "fx_rates",
            )
        for column in METADATA_COLUMNS:
            gate.check(check_not_null, df, column, table=name)

    return gate.finish()


if __name__ == "__main__":
    run_from_command_line(run, "dq-bronze-gate")
