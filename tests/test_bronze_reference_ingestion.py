"""Unit tests for Bronze reference (`projects` & `survey_questions`) ingestion."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, DoubleType, IntegerType, StringType, TimestampType

from spark_jobs.bronze.ingest_reference import run as run_ingest_reference
from spark_jobs.common.spark_session import join_path


def _write_projects_csv(landing_root: Path, rows: list[str]) -> None:
    projects_dir = landing_root / "projects"
    projects_dir.mkdir(parents=True, exist_ok=True)
    content = "\n".join(["project_id,client_id,budget_eur,status", *rows]) + "\n"
    (projects_dir / "projects.csv").write_text(content, encoding="utf-8")


def _write_survey_questions_json(landing_root: Path, items: list[dict[str, object]]) -> None:
    questions_dir = landing_root / "survey_questions"
    questions_dir.mkdir(parents=True, exist_ok=True)
    (questions_dir / "survey_questions.json").write_text(
        json.dumps(items, indent=2) + "\n", encoding="utf-8"
    )


def test_ingest_reference_bronze_both_tables_metadata_and_idempotency(
    spark: SparkSession, tmp_path: Path
) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"

    _write_projects_csv(
        landing_root,
        [
            "PRJ_0001,VIP_CORP_001,150000.0,Active",
            "PRJ_0002,CLI_0002,42500.5,Planned",
            "PRJ_0003,CLI_0003,80000.0,Completed",
        ],
    )
    _write_survey_questions_json(
        landing_root,
        [
            {
                "question_id": "Q01",
                "dimension": "enps",
                "scale_min": 0,
                "scale_max": 10,
                "prompt_text": "How likely are you to recommend our company?",
            },
            {
                "question_id": "Q02",
                "dimension": "work_life_balance",
                "scale_min": 1,
                "scale_max": 5,
                "prompt_text": "My workload allows a healthy work-life balance.",
            },
            {
                "question_id": "Q09",
                "dimension": "leadership_vision",
                "scale_min": 1,
                "scale_max": 5,
                "prompt_text": "I have confidence in senior leadership's direction.",
            },
        ],
    )

    # Call run() twice for the same batch_date to verify full-snapshot idempotency.
    run_ingest_reference(
        spark,
        batch_date="2026-01-01",
        landing_root=str(landing_root),
        lakehouse_root=str(lakehouse_root),
    )
    run_ingest_reference(
        spark,
        batch_date="2026-01-01",
        landing_root=str(landing_root),
        lakehouse_root=str(lakehouse_root),
    )

    # --- Verify bronze/projects ---
    projects_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "bronze", "projects")
    )
    assert projects_df.count() == 3
    assert isinstance(projects_df.schema["project_id"].dataType, StringType)
    assert isinstance(projects_df.schema["client_id"].dataType, StringType)
    assert isinstance(projects_df.schema["budget_eur"].dataType, DoubleType)
    assert isinstance(projects_df.schema["status"].dataType, StringType)
    assert isinstance(projects_df.schema["_batch_date"].dataType, DateType)
    assert isinstance(projects_df.schema["_ingested_at"].dataType, TimestampType)
    assert isinstance(projects_df.schema["_source_file"].dataType, StringType)
    assert (
        projects_df.filter(
            "_batch_date IS NULL OR _ingested_at IS NULL OR _source_file IS NULL"
        ).count()
        == 0
    )

    project_rows = projects_df.select(
        "project_id", "client_id", "budget_eur", "status", "_batch_date", "_source_file"
    ).collect()
    assert sorted(
        (r["project_id"], r["client_id"], r["budget_eur"], r["status"]) for r in project_rows
    ) == [
        ("PRJ_0001", "VIP_CORP_001", 150000.0, "Active"),
        ("PRJ_0002", "CLI_0002", 42500.5, "Planned"),
        ("PRJ_0003", "CLI_0003", 80000.0, "Completed"),
    ]
    assert {r["_batch_date"] for r in project_rows} == {date(2026, 1, 1)}
    assert all(r["_source_file"].endswith("/projects/projects.csv") for r in project_rows)

    # --- Verify bronze/survey_questions ---
    questions_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "bronze", "survey_questions")
    )
    assert questions_df.count() == 3
    assert isinstance(questions_df.schema["question_id"].dataType, StringType)
    assert isinstance(questions_df.schema["dimension"].dataType, StringType)
    assert isinstance(questions_df.schema["scale_min"].dataType, IntegerType)
    assert isinstance(questions_df.schema["scale_max"].dataType, IntegerType)
    assert isinstance(questions_df.schema["prompt_text"].dataType, StringType)
    assert isinstance(questions_df.schema["_batch_date"].dataType, DateType)
    assert isinstance(questions_df.schema["_ingested_at"].dataType, TimestampType)
    assert isinstance(questions_df.schema["_source_file"].dataType, StringType)
    assert (
        questions_df.filter(
            "_batch_date IS NULL OR _ingested_at IS NULL OR _source_file IS NULL"
        ).count()
        == 0
    )

    question_rows = questions_df.select(
        "question_id",
        "dimension",
        "scale_min",
        "scale_max",
        "prompt_text",
        "_batch_date",
        "_source_file",
    ).collect()
    assert sorted(
        (r["question_id"], r["dimension"], r["scale_min"], r["scale_max"], r["prompt_text"])
        for r in question_rows
    ) == [
        ("Q01", "enps", 0, 10, "How likely are you to recommend our company?"),
        ("Q02", "work_life_balance", 1, 5, "My workload allows a healthy work-life balance."),
        (
            "Q09",
            "leadership_vision",
            1,
            5,
            "I have confidence in senior leadership's direction.",
        ),
    ]
    assert {r["_batch_date"] for r in question_rows} == {date(2026, 1, 1)}
    assert all(
        r["_source_file"].endswith("/survey_questions/survey_questions.json") for r in question_rows
    )
