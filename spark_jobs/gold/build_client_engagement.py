"""Build `gold/gold_client_engagement` for one logical batch date.

Grain: `(client_id, client_tier, event_type, event_date)`, written with `replaceWhere`
on `_batch_date` so a rerun replaces the day instead of appending to it.
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from spark_jobs.common.crm import engagement
from spark_jobs.common.spark_session import get_spark_session


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Aggregate the day's clean Silver CRM events into the engagement mart.

    `run_id` is accepted for the shared Gold job contract; this job writes no audit rows.
    """
    engagement(spark, batch_date, lakehouse_root)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
