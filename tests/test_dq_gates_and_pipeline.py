"""DQ checks, layer gates, DAG wiring and an end-to-end idempotency test."""

from __future__ import annotations

import ast
import csv
import json
from datetime import date, timedelta
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from dq.checks import (
    check_expected_columns,
    check_no_silent_loss,
    check_non_empty_partition,
    check_scd2_no_overlaps,
    check_value_range,
)
from dq.framework import DQGateFailedError
from spark_jobs.bronze import dq_bronze_gate
from spark_jobs.gold import dq_gold_gate
from spark_jobs.run_pipeline import run_day
from spark_jobs.silver import dq_silver_gate

REPO = Path(__file__).resolve().parents[1]
COMMON = {"run_id": "test", "batch_date": "2026-01-02", "layer": "test", "table_name": "t"}


def test_non_empty_partition_allows_only_weekend_gaps(spark) -> None:
    empty = spark.createDataFrame([], "id STRING")
    options = {**COMMON, "allow_weekends_empty": True}
    assert check_non_empty_partition(empty, **options).status == "FAIL"  # Friday
    saturday = {**options, "batch_date": "2026-01-03"}
    assert check_non_empty_partition(empty, **saturday).status == "PASS"
    assert check_non_empty_partition(empty, **{**COMMON, "severity": "WARN"}).status == "WARN"
    assert check_non_empty_partition(spark.range(1), **COMMON).status == "PASS"


@pytest.mark.parametrize(
    ("versions", "failed"),
    [
        # Half-open intervals: valid_to equals the next valid_from.
        ([("2026-01-01", "2026-01-05"), ("2026-01-05", None)], 0),
        ([("2026-01-01", "2026-01-06"), ("2026-01-05", None)], 1),
        ([("2026-01-01", None), ("2026-01-05", None)], 1),  # two open versions
        ([("2026-01-05", "2026-01-05")], 1),  # empty interval
    ],
)
def test_scd2_overlaps(spark, versions, failed) -> None:
    rows = [("E1", start, end) for start, end in versions] + [("E2", "2026-01-01", None)]
    df = spark.createDataFrame(rows, "emp_id STRING, valid_from STRING, valid_to STRING")
    df = df.withColumn("valid_from", F.to_date("valid_from"))
    df = df.withColumn("valid_to", F.to_date("valid_to"))
    result = check_scd2_no_overlaps(df, run_id="test", batch_date="2026-01-06")
    assert (result.failed_count, result.status) == (failed, "FAIL" if failed else "PASS")


def test_silent_loss_columns_and_range(spark) -> None:
    bronze = spark.createDataFrame([("A",), ("A",), (" B",), ("C",), (None,)], "id STRING")
    silver = spark.createDataFrame([("A",)], "id STRING")
    quarantine = spark.createDataFrame([("B",)], "id STRING")
    lost = check_no_silent_loss(bronze, silver, quarantine, "id", **COMMON)
    assert (lost.status, lost.failed_count, lost.total_count) == ("FAIL", 1, 3)

    assert check_expected_columns(silver, ["id"], **COMMON).status == "PASS"
    assert check_expected_columns(silver, ["id", "x", "y"], **COMMON).failed_count == 2

    scores = spark.createDataFrame([(-101.0,), (0.0,), (None,)], "enps DOUBLE")
    result = check_value_range(scores, "enps", min_value=-100, max_value=100, **COMMON)
    assert (result.status, result.failed_count) == ("FAIL", 1)


def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")


def _landing(spark, root: Path, days: list[date]) -> None:
    """Small but complete delivery with one example of each important anomaly per day."""
    _write_csv(
        root / "clients/clients.csv",
        [{"client_id": "VIP_CORP_001", "client_name": "VIP", "tier": "Enterprise"}],
    )
    _write_csv(
        root / "projects/projects.csv",
        [
            {
                "project_id": "PRJ_0001",
                "client_id": "VIP_CORP_001",
                "budget_eur": 1000.0,
                "status": "Active",
            }
        ],
    )
    questions = [
        {
            "question_id": f"Q{n:02d}",
            "dimension": f"d{n}",
            "scale_min": 0 if n == 1 else 1,
            "scale_max": 10 if n == 1 else 5,
            "prompt_text": "?",
        }
        for n in range(1, 11)
    ]
    (root / "survey_questions").mkdir(parents=True)
    (root / "survey_questions/survey_questions.json").write_text(json.dumps(questions))

    for number, day in enumerate(days):
        part = f"date={day}/part-000"
        employee = {
            "emp_id": "EMP_1",
            "full_name": "Alice",
            "department": "Data",
            "role": "Engineer",
            "seniority_level": "Mid",
            "hourly_rate_eur": 60.0 if number == 0 else 80.0,  # raise on the second day
            "hire_date": "2024-01-01",
            "last_promotion_date": "2025-01-01",
            "work_mode": "Remote",
            "distance_km": 5.0,
            "manager_id": "",
            "is_active": "true",
            "termination_date": "",
            "churn_type": "",
            "snapshot_date": day,
        }
        _write_csv(root / f"employees/{part}.csv", [employee])
        valid = (f"TS-{day}-1", "EMP_1", "PRJ_0001", day, 8.0)
        too_long = (f"TS-{day}-2", "EMP_1", "PRJ_0001", day, 30.0)
        timesheets = root / f"timesheets/{part}.parquet"
        spark.createDataFrame(
            [valid, valid, too_long],
            "ts_id STRING, emp_id STRING, project_id STRING, work_date DATE, hours DOUBLE",
        ).write.parquet(str(timesheets))
        if day.weekday() < 5:
            pairs = [(a, b) for a in ("EUR", "USD", "CZK") for b in ("EUR", "USD", "CZK")]
            rates = [
                {"rate_date": str(day), "currency_from": a, "currency_to": b, "rate": 0.9}
                for a, b in pairs
                if a != b
            ]
            (root / f"fx_rates/date={day}").mkdir(parents=True)
            (root / f"fx_rates/{part}.json").write_text(json.dumps(rates))
        invoice = {
            "inv_id": f"INV-{day}-1",
            "client_id": "VIP_CORP_001",
            "project_id": "PRJ_0001",
            "amount": -100.0,
            "currency": "USD",
            "issued_at": day.strftime("%d.%m.%Y"),
            "paid_at": None,
        }
        orphan = {**invoice, "inv_id": f"INV-{day}-2", "project_id": "PRJ_ORPHAN_1"}
        _write_jsonl(root / f"invoices/{part}.jsonl", [invoice, orphan])
        expense = {
            "exp_id": f"EXP-{day}",
            "department": "Data",
            "category": "Training",
            "amount": 10.0,
            "currency": "EUR",
            "expense_date": day,
        }
        _write_csv(root / f"expenses/{part}.csv", [expense, expense])
        event = {
            "event_id": f"EVT-{day}",
            "client_id": "VIP_CORP_001",
            "event_type": "api_call",
            "timestamp": f"{day}T10:00:00Z",
            "payload": {
                "endpoint": "/v1",
                "status_code": 200,
                "latency_ms": 42.0,
                "region": "eu",
            },
        }
        _write_jsonl(root / f"crm_events/{part}.jsonl", [event])
        if date(2026, 1, 9) <= day <= date(2026, 1, 16):
            survey = {
                "survey_id": f"SRV-{day}",
                "emp_id": "EMP_1",
                "submitted_at": f"{day}T09:00:00Z",
                "enps_score": 9,
                "overall_comment": "ok",
                "answers": [
                    {
                        "question_id": q["question_id"],
                        "dimension": q["dimension"],
                        "numeric_score": 9 if q["question_id"] == "Q01" else 4,
                        "written_answer": "",
                    }
                    for q in questions
                ],
            }
            _write_jsonl(root / f"employee_surveys/{part}.jsonl", [survey, survey])


def _tables(lakehouse: Path) -> list[str]:
    zones = ("bronze", "silver", "silver_quarantine", "gold", "dq")
    return sorted(
        f"{zone}/{table.name}"
        for zone in zones
        if (lakehouse / zone).is_dir()
        for table in (lakehouse / zone).iterdir()
    )


def test_pipeline_is_idempotent_and_gates_stop_bad_data(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    friday = date(2026, 1, 9)  # first day of survey wave 1, followed by a weekend
    days = [friday + timedelta(days=i) for i in range(3)]
    _landing(spark, landing, days)

    def load(table: str):
        return spark.read.format("delta").load(str(lakehouse / table))

    def snapshot() -> dict[str, int]:
        return {table: load(table).count() for table in _tables(lakehouse)}

    for day in days:
        run_day(spark, str(day), str(landing), str(lakehouse))
    first = snapshot()

    assert first["silver/silver_fx_rates_daily"] == 3 * 6  # weekend is forward-filled
    assert first["silver/silver_employees_scd2"] == 2
    assert first["silver_quarantine/timesheets"] == 3
    assert first["silver_quarantine/invoices"] == 3
    assert load("silver/silver_invoices").filter("amount_eur = -90.0").count() == 3
    assert load("dq/dq_audit_results").filter("status = 'FAIL'").count() == 0
    layers = {r.layer for r in load("dq/dq_audit_results").select("layer").distinct().collect()}
    assert {"bronze", "silver", "silver_gate", "gold"} <= layers
    counts = load("dq/dq_daily_row_counts").filter("table_name = 'timesheets'").first()
    assert (counts.ingested_rows, counts.silver_rows) == (3, 1)
    assert (counts.quarantined_rows, counts.duplicates_removed) == (1, 1)

    # Re-run the OLDEST day after newer ones: nothing may be added, lost or truncated.
    run_day(spark, str(days[0]), str(landing), str(lakehouse))
    assert snapshot() == first

    # A lost Silver row must stop the pipeline, and the reason must be in the audit table.
    saturday = str(days[1])
    silver_path = str(lakehouse / "silver/silver_timesheets")
    nothing = load("silver/silver_timesheets").filter("1 = 0")
    (
        nothing.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_batch_date = DATE '{saturday}'")
        .partitionBy("_batch_date")
        .save(silver_path)
    )
    with pytest.raises(DQGateFailedError, match="no_silent_loss"):
        dq_silver_gate.run(spark, saturday, str(lakehouse), "broken")
    failed = load("dq/dq_audit_results").filter("run_id = 'broken' AND status = 'FAIL'")
    assert {r.check_name for r in failed.collect()} == {"non_empty_partition", "no_silent_loss"}

    # A day that was never ingested does not pass the Bronze gate.
    with pytest.raises(DQGateFailedError, match="non_empty_partition"):
        dq_bronze_gate.run(spark, "2026-01-12", str(lakehouse), "missing-day")

    # A mart with a duplicated grain or an impossible KPI does not pass the Gold gate.
    mart = load("gold/gold_client_engagement")
    mart.unionByName(mart).write.format("delta").mode("overwrite").save(
        str(lakehouse / "gold/gold_client_engagement")
    )
    with pytest.raises(DQGateFailedError, match="gold_client_engagement.unique_"):
        dq_gold_gate.run(spark, str(days[2]), str(lakehouse), "duplicated")


def test_dag_runs_every_job_exactly_once() -> None:
    """Works without Airflow installed (CI): compare job paths in the DAG with the repository."""
    tree = ast.parse((REPO / "dags/medallion_daily_dag.py").read_text(encoding="utf-8"))
    in_dag = [
        node.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", "") in {"spark_task", "gold_task"}
        and isinstance(node.args[0], ast.Constant)
    ]
    jobs = REPO / "spark_jobs"
    in_repo = [
        path.relative_to(jobs).as_posix()
        for layer in ("bronze", "silver", "gold")
        for path in (jobs / layer).glob("[!_]*.py")
        if "__main__" in path.read_text(encoding="utf-8")
    ]
    assert sorted(in_dag) == sorted(in_repo)
