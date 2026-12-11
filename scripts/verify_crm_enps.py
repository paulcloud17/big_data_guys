"""Verify both Silver jobs against the course archive in an isolated local Delta root."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common.spark_session import get_lakehouse_root, get_landing_root, get_spark_session
from spark_jobs.compare_crm_joins import add_stage_metrics, compare
from spark_jobs.silver.transform_clients import transform_clients
from spark_jobs.silver.transform_crm_events import run as crm
from spark_jobs.silver.transform_surveys import run as surveys

START = "2026-01-01"
FORTNIGHT = "2026-01-14"
FULL = "2026-07-19"
# These are test fixtures for the Bronze contracts, independent of the team's daily DAG.
SCHEMAS = {
    "crm_events": (
        "event_id STRING, client_id STRING, event_type STRING, timestamp STRING, payload STRING"
    ),
    "employee_surveys": (
        "survey_id STRING, emp_id STRING, submitted_at STRING, enps_score INT, "
        "overall_comment STRING, answers ARRAY<STRUCT<question_id:STRING, dimension:STRING, "
        "numeric_score:INT, written_answer:STRING>>"
    ),
}


def inputs(spark, root: Path, end: str) -> None:
    landing = Path(get_landing_root())
    ingest_clients(spark, START, str(landing), str(root))
    transform_clients(spark, START, str(root))
    catalog = spark.read.option("multiLine", "true").json(
        str(landing / "survey_questions/survey_questions.json")
    )
    catalog.write.format("delta").mode("overwrite").save(str(root / "bronze/survey_questions"))
    for name, schema in SCHEMAS.items():
        rows = (
            spark.read.schema(schema)
            .option("mode", "FAILFAST")
            .json(str(landing / name))
            .filter(F.col("date").between(START, end))
            .withColumn("_batch_date", F.to_date("date"))
            .drop("date")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.input_file_name())
        )
        (
            rows.repartition(8, "_batch_date")
            .write.format("delta")
            .partitionBy("_batch_date")
            .mode("overwrite")
            .save(str(root / "bronze" / name))
        )


def reconcile(spark, root: Path, end: str) -> dict:
    def read(name):
        return (
            spark.read.format("delta")
            .load(str(root / name))
            .filter(F.col("_batch_date").between(START, end))
        )

    events = read("silver/silver_crm_events")
    responses = read("silver/silver_survey_responses")
    answers = read("silver/silver_survey_answers")
    bad = read("silver_quarantine/survey_answers")
    all_answers = answers.unionByName(bad.drop("dq_reasons"))
    counts = {
        "events": events.count(),
        "vip": events.filter("client_id = 'VIP_CORP_001'").count(),
        "raw": read("bronze/employee_surveys").count(),
        "surveys": responses.count(),
        "invalid_q01": responses.filter("NOT is_valid_enps").count(),
        "valid_answers": answers.count(),
        "quarantined": bad.count(),
        "blank": all_answers.filter("NOT has_written_comment").count(),
    }
    expected = (
        (42507, 19151, 787, 746, 4, 7422, 38, 62)
        if end == FORTNIGHT
        else (601497, 270855, 2059, 1954, 11, 19431, 109, 178)
    )
    if tuple(counts.values()) != expected:
        raise AssertionError(f"{end}: {counts} / expected {dict(zip(counts, expected))}")
    if responses.select("survey_id").distinct().count() != counts["surveys"]:
        raise AssertionError("Non-unique survey_id")
    if answers.filter("numeric_score NOT BETWEEN scale_min AND scale_max").take(1):
        raise AssertionError("Invalid answer reached Silver")
    if end == FORTNIGHT:
        distribution = responses.groupBy("enps_category").count().collect()
        categories = {r.enps_category: r["count"] for r in distribution}
        if categories != {"Promoter": 53, "Passive": 146, "Detractor": 543, None: 4}:
            raise AssertionError(f"Incorrect eNPS distribution: {categories}")
    print(f"PASS {end}: {counts}", flush=True)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, choices=[14, 200], default=200)
    args = parser.parse_args()
    end = FULL if args.days == 200 else FORTNIGHT
    root = Path(get_lakehouse_root()) / "crm_enps_verification"
    root.mkdir(exist_ok=True, parents=True)
    session = get_spark_session(
        "crm-enps-verification",
        shuffle_partitions=4,
        extra_conf={"spark.databricks.delta.snapshotPartitions": "2"},
    )
    session.sparkContext.setLogLevel("ERROR")
    evidence = None
    results = {}
    try:
        print(f"Building isolated Bronze fixtures through {end} in {root}", flush=True)
        inputs(session, root, end)
        print("Measuring CRM joins", flush=True)
        evidence = compare(session, str(root), START, end)
        print("Writing Silver CRM events", flush=True)
        crm(session, START, str(root), "verify-crm", end_date=end)
        print("Writing Silver submissions and answers", flush=True)
        surveys(session, START, str(root), "verify-enps", end_date=end)
        results[FORTNIGHT] = reconcile(session, root, FORTNIGHT)
        if end == FULL:
            results[FULL] = reconcile(session, root, FULL)
    finally:
        session.stop()
        if evidence is not None:
            measured = add_stage_metrics(evidence)
            measured["verified_counts"] = results
            output = json.dumps(measured, indent=2)
            (root / "spark_metrics.json").write_text(output + "\n", encoding="utf-8")
            print(output, flush=True)


if __name__ == "__main__":
    main()
