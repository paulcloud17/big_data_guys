"""Parse the five CRM payloads and enrich events with the broadcast client dimension."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.silver._crm_enps import Batch, blank, reasons

# Keep one stable Delta schema even if a particular batch has only one event type.
PAYLOADS = {
    "page_view": {
        "path": "STRING",
        "referrer": "STRING",
        "duration_sec": "INT",
        "device": "STRING",
    },
    "support_ticket": {
        "ticket_id": "STRING",
        "severity": "STRING",
        "module": "STRING",
        "sla_hours": "INT",
    },
    "contract_renewal": {
        "opportunity_id": "STRING",
        "stage": "STRING",
        "arr_delta_eur": "DECIMAL(18,2)",
        "probability": "DOUBLE",
    },
    "api_call": {
        "endpoint": "STRING",
        "status_code": "INT",
        "latency_ms": "DOUBLE",
        "region": "STRING",
    },
    "meeting_logged": {
        "meeting_type": "STRING",
        "attendees_count": "INT",
        "outcome": "STRING",
        "next_step_days": "INT",
    },
}
PAYLOAD_SCHEMA = (
    ", ".join(f"{name} {dtype}" for fields in PAYLOADS.values() for name, dtype in fields.items())
    + ", _corrupt_record STRING"
)


def client_lookup(clients: DataFrame) -> DataFrame:
    return clients.select("client_id", F.col("tier").alias("client_tier"))


def enrich_events(events: DataFrame, clients: DataFrame) -> DataFrame:
    """Retain unmatched clients for quarantine. Only the small dimension is broadcast."""
    normalized = (
        events.withColumn("event_id", F.trim("event_id"))
        .withColumn("client_id", F.trim("client_id"))
        .withColumn("event_type", F.trim("event_type"))
        .withColumn("event_ts", F.try_to_timestamp("timestamp"))
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumnRenamed("payload", "payload_raw")
    )
    joined = normalized.join(F.broadcast(client_lookup(clients)), "client_id", "left")
    parsed = joined.withColumn("_parsed", F.from_json("payload_raw", PAYLOAD_SCHEMA))
    fields = [
        F.when(F.col("event_type") == event_type, F.col(f"_parsed.{name}")).alias(name)
        for event_type, schema in PAYLOADS.items()
        for name in schema
    ]
    errors = reasons(
        (blank("event_id"), "missing_event_id"),
        (blank("client_id"), "missing_client_id"),
        (~blank("client_id") & F.col("client_tier").isNull(), "unknown_client"),
        (blank("event_type"), "missing_event_type"),
        (~blank("event_type") & ~F.col("event_type").isin(*PAYLOADS), "unknown_event_type"),
        (F.col("event_ts").isNull(), "invalid_timestamp"),
        (F.col("event_date") != F.col("_batch_date"), "unexpected_event_date"),
        (
            F.col("_parsed").isNull() | F.col("_parsed._corrupt_record").isNotNull(),
            "invalid_payload",
        ),
    )
    return parsed.select("*", *fields, errors.alias("dq_reasons")).drop("_parsed")


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    *,
    end_date: str | None = None,
) -> None:
    batch = Batch(spark, batch_date, lakehouse_root, run_id, end_date)
    events = batch.read("bronze", "crm_events").filter(batch.predicate)
    clients = batch.read("silver", "silver_clients")
    rows = enrich_events(events, clients).persist()
    try:
        valid = F.size("dq_reasons") == 0
        counts = rows.groupBy("_batch_date").agg(
            F.count("*").alias("total"),
            F.count(F.when(valid, 1)).alias("clean"),
            F.countDistinct(F.when(valid, F.col("event_id"))).alias("distinct_ids"),
        )
        stats = {r._batch_date: r for r in counts.collect()}
        for day in batch.days:
            r = stats.get(day)
            total = r.total if r else 0
            clean = r.clean if r else 0
            duplicate = clean - r.distinct_ids if r else 0
            batch.check(day, "silver_crm_events", "non_empty", int(not clean), 1, hard=True)
            batch.check(day, "silver_crm_events", "unique_event_id", duplicate, clean, hard=True)
            batch.check(day, "silver_crm_events", "quarantined_events", total - clean, total)
        batch.audit()
        batch.split(rows, "crm_events")
    finally:
        rows.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--end-date", help="Last day of an inclusive backfill")
    parser.add_argument("--lakehouse-root")
    parser.add_argument("--run-id")
    args = parser.parse_args()
    session = get_spark_session("silver-transform-crm-events")
    try:
        run(session, args.batch_date, args.lakehouse_root, args.run_id, end_date=args.end_date)
    finally:
        session.stop()
