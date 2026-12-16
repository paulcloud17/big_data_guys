"""Shared plumbing of the Bronze, Silver and Gold DQ gates."""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Callable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.batch_date import validate_batch_date
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path


class Gate:
    """Collects check results of one layer, stores them and then stops the DAG if needed."""

    def __init__(
        self,
        spark: SparkSession,
        layer: str,
        batch_date: str,
        lakehouse_root: str | None,
        run_id: str | None,
    ):
        self.spark = spark
        self.layer = layer
        self.batch_date = validate_batch_date(batch_date)
        self.root = get_lakehouse_root(lakehouse_root)
        self.run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
        self.results: list[DQCheckResult] = []

    def exists(self, zone: str, table: str) -> bool:
        return DeltaTable.isDeltaTable(self.spark, join_path(self.root, zone, table))

    def table(self, zone: str, table: str) -> DataFrame:
        return self.spark.read.format("delta").load(join_path(self.root, zone, table))

    def day(self, zone: str, table: str) -> DataFrame:
        """Rows of this batch only."""
        return self.table(zone, table).filter(
            F.col("_batch_date") == F.to_date(F.lit(self.batch_date))
        )

    def check(self, function: Callable[..., DQCheckResult], *args, table: str, **options) -> None:
        self.results.append(
            function(
                *args,
                table_name=table,
                layer=self.layer,
                batch_date=self.batch_date,
                run_id=self.run_id,
                **options,
            )
        )

    def finish(self) -> list[DQCheckResult]:
        """Audit first, then enforce: a failed gate must still be visible in the audit table."""
        write_audit_results(
            self.spark, self.results, join_path(self.root, "dq", "dq_audit_results")
        )
        enforce_dq_gate(self.results)
        return self.results


def run_from_command_line(run: Callable[..., list[DQCheckResult]], app_name: str) -> None:
    parser = argparse.ArgumentParser(description=app_name)
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    args = parser.parse_args()
    spark = get_spark_session(app_name)
    try:
        for r in run(spark, args.batch_date, args.lakehouse_root, args.run_id):
            print(f"[{r.status}] {r.table_name}.{r.check_name} {r.failed_count}/{r.total_count}")
    finally:
        spark.stop()
