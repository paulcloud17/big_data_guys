"""Shared helpers for the CRM Silver and Gold Delta jobs."""

from datetime import date

from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, join_path


def table_path(root, layer, name):
    return join_path(get_lakehouse_root(root), layer, name)


def write_day(df, path, day):
    day = date.fromisoformat(day).isoformat()
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = DATE '{day}'")
        .save(path)
    )


def client_lookup(spark, root):
    return (
        spark.read.format("delta")
        .load(table_path(root, "silver", "silver_clients"))
        .select("client_id", F.col("tier").alias("client_tier"))
    )


def silver_events(spark, day, root=None):
    """Keep the original local CRM backfill on the same Silver job as the team."""
    from spark_jobs.silver.transform_crm_events import run

    run(spark, day, root)


def engagement(spark, day, root=None):
    rows = spark.read.format("delta").load(table_path(root, "silver", "silver_crm_events"))
    api_latency = F.when(F.col("event_type") == "api_call", F.col("latency_ms"))
    critical = (F.col("event_type") == "support_ticket") & (F.lower("severity") == "critical")
    renewal = F.col("event_type") == "contract_renewal"
    metrics = (
        rows.filter(F.col("_batch_date") == day)
        .groupBy("_batch_date", "event_date", "client_id", "client_tier", "event_type")
        .agg(
            F.count("*").alias("event_count"),
            F.avg(api_latency).alias("avg_api_latency_ms"),
            F.count(api_latency).alias("api_latency_count"),
            F.sum(F.when(critical, 1).otherwise(0)).alias("critical_ticket_count"),
            F.sum(F.when(renewal, F.col("arr_delta_eur")).otherwise(0)).alias(
                "pipeline_arr_delta_eur"
            ),
        )
    )
    write_day(metrics, table_path(root, "gold", "gold_client_engagement"), day)
