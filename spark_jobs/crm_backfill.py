"""Run CRM daily jobs, reconcile counts, and optionally repeat a date range."""

import argparse
from datetime import date, timedelta

from pyspark.sql import functions as F

from spark_jobs.bronze.ingest_crm_surveys import run as ingest_crm_surveys
from spark_jobs.common.crm import engagement, silver_events, table_path
from spark_jobs.common.spark_session import get_spark_session


def check(spark, day):
    def daily(layer, name):
        return (
            spark.read.format("delta")
            .load(table_path(None, layer, name))
            .filter(F.col("_batch_date") == day)
        )

    bronze = daily("bronze", "crm_events").count()
    good = daily("silver", "silver_crm_events").count()
    bad = daily("silver_quarantine", "crm_events").count()
    gold = daily("gold", "gold_client_engagement")
    total = gold.agg(F.sum("event_count")).first()[0] or 0
    if bronze != good + bad or good != total:
        raise ValueError(f"{day}: bronze={bronze}, silver={good}, quarantined={bad}, gold={total}")
    print(f"{day}: {bronze} raw, {good} clean, {bad} quarantined, {total} reported")
    return bronze, good, bad, total


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--repeat", action="store_true")
    args = parser.parse_args()
    if args.end < args.start:
        parser.error("--end must be on or after --start")
    spark = get_spark_session("crm-backfill")
    try:
        day = args.start
        while day <= args.end:
            key = day.isoformat()
            previous = None
            for _ in range(2 if args.repeat else 1):
                ingest_crm_surveys(spark, key)
                silver_events(spark, key)
                engagement(spark, key)
                result = check(spark, key)
                if previous is not None and result != previous:
                    raise ValueError(f"Row counts changed on rerun for {key}")
                previous = result
            day += timedelta(days=1)
    finally:
        spark.stop()
