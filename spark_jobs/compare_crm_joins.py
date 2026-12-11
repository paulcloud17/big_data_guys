"""Measure two physical joins on identical CRM input using Spark History Server events."""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import date
from pathlib import Path
from statistics import median
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.transform_crm_events import client_lookup


def compare(spark: SparkSession, root: str, start: str, end: str) -> dict:
    """Compare equivalent left joins. No settings from this session leak into production."""
    sql = spark.newSession()
    sql.conf.set("spark.sql.adaptive.enabled", "false")
    sql.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    sql.conf.set("spark.sql.shuffle.partitions", "8")
    sc = sql.sparkContext
    if sc.getConf().get("spark.eventLog.enabled", "false") != "true":
        raise RuntimeError("Enable Spark event logging with SPARK_EVENT_LOG_DIR")
    directory = urlparse(sc.getConf().get("spark.eventLog.dir"))
    if directory.scheme != "file":
        raise ValueError("This benchmark reads the project's local Spark event log")
    events = (
        sql.read.format("delta")
        .load(join_path(root, "bronze", "crm_events"))
        .filter(F.col("_batch_date").between(date.fromisoformat(start), date.fromisoformat(end)))
        .select("event_id", F.trim("client_id").alias("client_id"))
        .repartition(8)
        .cache()
    )
    clients = client_lookup(
        sql.read.format("delta").load(join_path(root, "silver", "silver_clients"))
    ).cache()
    report = {
        "application": sc.applicationId,
        "log": str(Path(unquote(directory.path)) / sc.applicationId),
        "start": start,
        "end": end,
        "runs": {},
    }
    try:
        # Materialize both inputs before timing. The initial repartition is not part of the join.
        report["events"] = events.count()
        report["vip"] = events.filter(F.col("client_id") == "VIP_CORP_001").count()
        report["clients"] = clients.count()
        if not report["vip"] or not report["clients"]:
            raise ValueError("Expected both VIP events and a populated client dimension")

        expected = None
        for hint, operator in (("merge", "SortMergeJoin"), ("broadcast", "BroadcastHashJoin")):
            sc.setJobGroup(operator, f"CRM {operator} {start}..{end}")
            joined = events.join(clients.hint(hint), "client_id", "left")
            # Consume both sides. The partial aggregate shares the join stage in each run.
            query = joined.groupBy("client_tier").agg(
                F.count("*").alias("count"),
                F.sum(F.xxhash64("event_id", "client_id").cast("decimal(38,0)")).alias("checksum"),
            )
            plan = query._jdf.queryExecution().executedPlan().toString()
            if operator not in plan:
                raise RuntimeError(f"Expected {operator} but got {plan}")
            result = {r.client_tier: (r["count"], r.checksum) for r in query.collect()}
            if sum(value[0] for value in result.values()) != report["events"]:
                raise AssertionError("Client dimension multiplied event rows")
            if expected is not None and result != expected:
                raise AssertionError("Counts or per-tier event checksums differ")
            expected = result
            report["runs"][operator] = {"job": max(sc.statusTracker().getJobIdsForGroup(operator))}
    finally:
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        events.unpersist()
        clients.unpersist()
    return report


def add_stage_metrics(report: dict) -> dict:
    """Read the same task events as the History Server, after Spark has closed the log."""
    jobs = {run["job"]: run for run in report["runs"].values()}
    stages = {}
    parents = {}
    tasks = defaultdict(list)
    with Path(report.pop("log")).open(encoding="utf-8") as stream:
        for line in stream:
            if not line.startswith(
                (
                    '{"Event":"SparkListenerJobStart"',
                    '{"Event":"SparkListenerStageCompleted"',
                    '{"Event":"SparkListenerTaskEnd"',
                )
            ):
                continue
            event = json.loads(line)
            if event["Event"] == "SparkListenerJobStart" and event["Job ID"] in jobs:
                # The final stage reduces the tiny tier totals. Its parent performed the join.
                final = max(event["Stage Infos"], key=lambda s: s["Stage ID"])
                (parent,) = final["Parent IDs"]
                parents[event["Job ID"]] = next(
                    s for s in event["Stage Infos"] if s["Stage ID"] == parent
                )
            elif event["Event"] == "SparkListenerStageCompleted":
                info = event["Stage Info"]
                if not info.get("Failure Reason"):
                    stages[info["Stage ID"]] = info
            elif event["Event"] == "SparkListenerTaskEnd":
                if event["Task End Reason"]["Reason"] == "Success":
                    tasks[event["Stage ID"], event["Stage Attempt ID"]].append(event)

    for job, run in jobs.items():
        parent = parents[job]
        stage = stages.get(parent["Stage ID"])
        if stage is None:
            # A reused shuffle can be listed under a skipped stage ID. Match its exact RDDs.
            ids = {r["RDD ID"] for r in parent["RDD Info"]}
            stage = next(
                info
                for info in reversed(stages.values())
                if info["Stage ID"] < parent["Stage ID"]
                and {r["RDD ID"] for r in info["RDD Info"]} == ids
            )
        run["stage"] = stage["Stage ID"]
        run["attempt"] = stage["Stage Attempt ID"]
        records = tasks[run["stage"], run["attempt"]]
        times = [r["Task Info"]["Finish Time"] - r["Task Info"]["Launch Time"] for r in records]
        metrics = [r["Task Metrics"] for r in records]
        reads = [m["Shuffle Read Metrics"] for m in metrics]
        run.update(
            tasks=len(times),
            stage_ms=stage["Completion Time"] - stage["Submission Time"],
            max_task_ms=max(times),
            median_task_ms=median(times),
            max_shuffle_bytes=max(r["Local Bytes Read"] + r["Remote Bytes Read"] for r in reads),
            memory_spill_bytes=sum(m["Memory Bytes Spilled"] for m in metrics),
            disk_spill_bytes=sum(m["Disk Bytes Spilled"] for m in metrics),
        )
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--end-date")
    parser.add_argument("--lakehouse-root")
    args = parser.parse_args()
    session = get_spark_session("crm-skew-comparison")
    try:
        evidence = compare(
            session,
            get_lakehouse_root(args.lakehouse_root),
            args.batch_date,
            args.end_date or args.batch_date,
        )
    finally:
        session.stop()
    print(json.dumps(add_stage_metrics(evidence), indent=2))
