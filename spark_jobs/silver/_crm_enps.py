"""Date-scoped Delta writes and DQ results shared by the CRM and eNPS jobs."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, join_path


def blank(name: str) -> Column:
    return F.coalesce(F.col(name).rlike(r"(?U)^\s*$"), F.lit(True))


def reasons(*rules: tuple[Column, str]) -> Column:
    values = F.array(*(F.when(condition, message) for condition, message in rules))
    return F.filter(values, lambda item: item.isNotNull())


class Batch:
    """One day by default, or an inclusive range for a contiguous backfill."""

    def __init__(
        self,
        spark: SparkSession,
        batch_date: str,
        lakehouse_root: str | None,
        run_id: str | None,
        end_date: str | None,
    ):
        self.spark = spark
        self.root = get_lakehouse_root(lakehouse_root)
        self.start = date.fromisoformat(batch_date)
        self.end = date.fromisoformat(end_date or batch_date)
        if self.end < self.start:
            raise ValueError("end_date must be on or after batch_date")
        day_count = (self.end - self.start).days + 1
        self.days = [self.start + timedelta(days=i) for i in range(day_count)]
        self.predicate = f"_batch_date BETWEEN DATE '{self.start}' AND DATE '{self.end}'"
        self.run_id = run_id or f"manual-{self.start}-{self.end}"
        self.checks: list[DQCheckResult] = []

    def exists(self, layer: str, table: str) -> bool:
        from delta.tables import DeltaTable

        return DeltaTable.isDeltaTable(self.spark, join_path(self.root, layer, table))

    def read(self, layer: str, table: str) -> DataFrame:
        return self.spark.read.format("delta").load(join_path(self.root, layer, table))

    def write(self, df: DataFrame, layer: str, table: str) -> None:
        # Even an empty replacement must clear stale rows from corrected batches.
        if self.start != self.end:
            df = df.repartition("_batch_date")
        (
            df.write.format("delta")
            .partitionBy("_batch_date")
            .mode("overwrite")
            .option("replaceWhere", self.predicate)
            .option("mergeSchema", "true")
            .save(join_path(self.root, layer, table))
        )

    def split(self, evaluated: DataFrame, table: str) -> None:
        bad = F.size("dq_reasons") > 0
        self.write(evaluated.filter(bad), "silver_quarantine", table)
        self.write(evaluated.filter(~bad).drop("dq_reasons"), "silver", f"silver_{table}")

    def check(
        self,
        day: date,
        table: str,
        name: str,
        failed: int,
        total: int,
        *,
        hard: bool = False,
    ) -> None:
        self.checks.append(
            DQCheckResult(
                run_id=self.run_id,
                batch_date=day,
                layer="silver",
                table_name=table,
                check_name=name,
                severity="ERROR" if hard else "WARN",
                status=("FAIL" if hard else "WARN") if failed else "PASS",
                failed_count=failed,
                total_count=total,
                checked_at=datetime.now(timezone.utc),
            )
        )

    def audit(self) -> None:
        write_audit_results(self.spark, self.checks, join_path(self.root, "dq", "dq_audit_results"))
        enforce_dq_gate(self.checks)
