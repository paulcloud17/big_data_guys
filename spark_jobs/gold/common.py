"""Shared helpers of the Gold marts.

Every mart is rebuilt from all Silver data that exists and overwritten in one Delta commit.
Running a day twice, or in any order, therefore gives the same table. The DQ gate
`dq_gold_gate` validates the result afterwards.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path


def read_silver(spark: SparkSession, lakehouse_root: str | None, table: str) -> DataFrame:
    return spark.read.format("delta").load(
        join_path(get_lakehouse_root(lakehouse_root), "silver", table)
    )


def silver_exists(spark: SparkSession, lakehouse_root: str | None, *tables: str) -> bool:
    root = get_lakehouse_root(lakehouse_root)
    return all(DeltaTable.isDeltaTable(spark, join_path(root, "silver", table)) for table in tables)


def write_gold(df: DataFrame, lakehouse_root: str | None, table: str) -> None:
    path = join_path(get_lakehouse_root(lakehouse_root), "gold", table)
    df.withColumn("_gold_updated_at", F.current_timestamp()).write.format("delta").mode(
        "overwrite"
    ).option("overwriteSchema", "true").save(path)


def year_month(column_name: str) -> Column:
    return F.date_format(F.col(column_name), "yyyy-MM")


def safe_pct(numerator: Column, denominator: Column) -> Column:
    """`numerator / denominator * 100`, NULL when the denominator is NULL or 0."""
    return F.when(denominator != 0, numerator / denominator * 100)


def join_employee_versions(facts: DataFrame, scd2: DataFrame, date_col: str) -> DataFrame:
    """Point-in-time left join on the half-open interval `[valid_from, valid_to)`."""
    f, e = facts.alias("f"), scd2.alias("e")
    condition = (
        (F.col("f.emp_id") == F.col("e.emp_id"))
        & (F.col(f"f.{date_col}") >= F.col("e.valid_from"))
        & (F.col("e.valid_to").isNull() | (F.col(f"f.{date_col}") < F.col("e.valid_to")))
    )
    employee_cols = [F.col(f"e.{c}") for c in scd2.columns if c not in facts.columns]
    return f.join(e, condition, "left").select("f.*", *employee_cols)


def run_cli(app_name: str, description: str, run: Callable) -> None:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    args = parser.parse_args()
    spark = get_spark_session(app_name)
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
