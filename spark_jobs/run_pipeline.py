"""Run the whole pipeline for a date range in ONE Spark session.

Airflow starts a new Spark application for every task, which is right for daily operation
but slow for 200 days. This runner calls the same jobs in the same order as the DAG.

    spark-submit spark_jobs/run_pipeline.py --start-date 2026-01-01 --end-date 2026-01-14
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable
from datetime import date, timedelta

from pyspark.sql import SparkSession

from spark_jobs import refresh_reporting
from spark_jobs.bronze import (
    dq_bronze_gate,
    ingest_clients,
    ingest_crm_surveys,
    ingest_finance,
    ingest_hr,
    ingest_reference,
)
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold import (
    build_client_engagement,
    build_department_finance,
    build_employee_churn_features,
    build_hr_enps_analytics,
    build_project_profitability,
    dq_gold_gate,
)
from spark_jobs.silver import (
    dq_silver_gate,
    transform_clients,
    transform_crm_events,
    transform_employees_scd2,
    transform_fx_rates,
    transform_invoices_expenses,
    transform_projects,
    transform_surveys,
    transform_timesheets,
)

BRONZE_JOBS: tuple[Callable, ...] = (
    ingest_clients.ingest_clients,
    ingest_reference.run,
    ingest_hr.run,
    ingest_finance.run,
    ingest_crm_surveys.run,
)
SILVER_JOBS: tuple[Callable, ...] = (
    dq_bronze_gate.run,
    transform_clients.transform_clients,
    transform_projects.run,
    transform_employees_scd2.run,
    transform_fx_rates.run,
    transform_timesheets.run,
    transform_invoices_expenses.run,
    transform_crm_events.run,
    transform_surveys.run,
    dq_silver_gate.run,
)
GOLD_JOBS: tuple[Callable, ...] = (
    build_project_profitability.run,
    build_department_finance.run,
    build_client_engagement.run,
    build_hr_enps_analytics.run,
    build_employee_churn_features.run,
)
FINAL_JOBS: tuple[Callable, ...] = (dq_gold_gate.run, refresh_reporting.run)


def run_day(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    run_id = f"runner-{batch_date}"
    for job in BRONZE_JOBS:
        job(spark, batch_date, landing_root, lakehouse_root)
    for job in SILVER_JOBS:
        job(spark, batch_date, lakehouse_root, run_id)
    for job in GOLD_JOBS:
        try:
            job(spark, batch_date, lakehouse_root, run_id)
        except NotImplementedError:
            print(f"SKIPPED {job.__module__}: not implemented yet")
    for job in FINAL_JOBS:
        job(spark, batch_date, lakehouse_root, run_id)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the pipeline for an inclusive date range.")
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    args = parser.parse_args()
    if args.end_date < args.start_date:
        parser.error("--end-date must be on or after --start-date")

    spark = get_spark_session(
        "pipeline-backfill",
        extra_conf={
            # One session runs thousands of small jobs: keep their history out of memory.
            "spark.eventLog.enabled": "false",
            "spark.sql.ui.retainedExecutions": "20",
            "spark.ui.retainedJobs": "100",
            "spark.ui.retainedStages": "100",
            # Delta uses 50 tasks per table snapshot by default, too many for our table sizes.
            "spark.databricks.delta.snapshotPartitions": "4",
        },
    )
    try:
        day = args.start_date
        while day <= args.end_date:
            started = time.monotonic()
            run_day(spark, day.isoformat(), args.landing_root, args.lakehouse_root)
            print(f"DONE {day} in {time.monotonic() - started:.0f} s", flush=True)
            day += timedelta(days=1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
