"""Daily Medallion Lakehouse DAG: Landing -> Bronze -> Silver -> Gold with DQ gates.

Every task works on exactly one logical date (`{{ ds }}`) and replaces only the data of that
date, so retries, re-runs and backfills never duplicate rows. Design notes:
`docs/orchestration_dq.md`.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)

JOBS_ROOT = "/opt/workspace/spark_jobs"
# The worker has 2 cores and 2 GB. Without limits the first application takes both cores
# and every other parallel task waits for resources.
SPARK_SUBMIT = (
    'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
    "--conf spark.cores.max=1 --conf spark.executor.memory=768m"
)
SKIP_EXIT_CODE = 99


def _on_task_failure(context: dict) -> None:
    """Log structured failure context for Airflow task alerts/troubleshooting."""
    ti = context.get("task_instance")
    logger.error(
        "Task failed: dag_id=%s task_id=%s logical_date=%s run_id=%s try=%s error=%s",
        getattr(ti, "dag_id", None),
        getattr(ti, "task_id", None),
        context.get("ds"),
        context.get("run_id"),
        getattr(ti, "try_number", None),
        context.get("exception"),
    )


def spark_task(job: str, *, pass_run_id: bool = True, **operator_args) -> BashOperator:
    """One Spark job as one task; the task is named after the script."""
    run_id = ' --run-id "{{ run_id }}"' if pass_run_id else ""
    return BashOperator(
        task_id=job.rsplit("/", 1)[-1].removesuffix(".py"),
        bash_command=f'{SPARK_SUBMIT} {JOBS_ROOT}/{job} --batch-date "{{{{ ds }}}}"{run_id}',
        **operator_args,
    )


def gold_task(job: str) -> BashOperator:
    """Gold job that shows as `skipped` while its script is still the starter stub."""
    task = spark_task(job, skip_on_exit_code=SKIP_EXIT_CODE)
    task.bash_command = (
        f'if grep -q "raise NotImplementedError" {JOBS_ROOT}/{job}; then '
        f'echo "{job} is not implemented yet"; exit {SKIP_EXIT_CODE}; fi; {task.bash_command}'
    )
    return task


DEFAULT_ARGS = {
    "owner": "big_data_guys",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}


with DAG(
    dag_id="medallion_daily_pipeline",
    description="Landing -> Bronze -> Silver -> Gold with hard and soft DQ gates",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    # Last day of the 70-day holdout: there are no landing files after it.
    end_date=datetime(2026, 9, 27),
    catchup=False,
    max_active_runs=1,  # SCD2 history must be built day by day
    max_active_tasks=2,  # matches the two worker cores
    tags=["lakehouse", "medallion", "spark"],
) as dag:
    # Fails early when a mandatory file is missing. `employee_surveys` is not listed: it
    # arrives only in pulse waves and `ingest_crm_surveys` knows their dates.
    sense_landing_files = BashOperator(
        task_id="sense_landing_files",
        bash_command="""
        set -euo pipefail
        ROOT="${LANDING_ROOT:-/opt/workspace/data/landing}"
        DS="{{ ds }}"
        FILES="clients/clients.csv
        projects/projects.csv
        survey_questions/survey_questions.json
        employees/date=${DS}/part-000.csv
        timesheets/date=${DS}/part-000.parquet
        invoices/date=${DS}/part-000.jsonl
        expenses/date=${DS}/part-000.csv
        crm_events/date=${DS}/part-000.jsonl"
        if [ "$(date -d "${DS}" +%u)" -le 5 ]; then
          FILES="${FILES} fx_rates/date=${DS}/part-000.json"
        fi
        MISSING=0
        for FILE in ${FILES}; do
          [ -s "${ROOT}/${FILE}" ] || { echo "Missing or empty: ${ROOT}/${FILE}"; MISSING=1; }
        done
        exit "${MISSING}"
        """,
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        spark_task("bronze/ingest_clients.py", pass_run_id=False)
        spark_task("bronze/ingest_reference.py", pass_run_id=False)
        spark_task("bronze/ingest_hr.py", pass_run_id=False)
        spark_task("bronze/ingest_finance.py", pass_run_id=False)
        spark_task("bronze/ingest_crm_surveys.py", pass_run_id=False)

    dq_bronze_gate = spark_task("bronze/dq_bronze_gate.py")

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Wave A: dimensions and FX rates
        clients = spark_task("silver/transform_clients.py")
        projects = spark_task("silver/transform_projects.py")
        employees_scd2 = spark_task("silver/transform_employees_scd2.py")
        fx_rates = spark_task("silver/transform_fx_rates.py")
        # Wave B: facts that look something up in wave A (surveys need only Bronze)
        timesheets = spark_task("silver/transform_timesheets.py")
        invoices_expenses = spark_task("silver/transform_invoices_expenses.py")
        crm_events = spark_task("silver/transform_crm_events.py")
        surveys = spark_task("silver/transform_surveys.py")

        employees_scd2 >> timesheets
        [projects, fx_rates] >> invoices_expenses
        clients >> crm_events

    dq_silver_gate = spark_task("silver/dq_silver_gate.py")

    with TaskGroup(group_id="gold_marts") as gold_marts:
        gold_task("gold/build_project_profitability.py")
        gold_task("gold/build_department_finance.py")
        gold_task("gold/build_client_engagement.py")
        gold_task("gold/build_hr_enps_analytics.py")
        gold_task("gold/build_employee_churn_features.py")

    # `none_failed`: skipped stubs are fine, a failed mart is not.
    dq_gold_gate = spark_task("gold/dq_gold_gate.py", trigger_rule="none_failed")

    refresh_reporting_layer = BashOperator(
        task_id="refresh_reporting_layer",
        bash_command=(
            f"{SPARK_SUBMIT} {JOBS_ROOT}/refresh_reporting.py "
            '--batch-date "{{ ds }}" --run-id "{{ run_id }}"'
        ),
    )

    (
        sense_landing_files
        >> bronze_ingest
        >> dq_bronze_gate
        >> silver_transform
        >> dq_silver_gate
        >> gold_marts
        >> dq_gold_gate
        >> refresh_reporting_layer
    )
