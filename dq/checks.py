"""Data Quality check library (Section 4.3 of `docs/STUDENT_ASSIGNMENT.md`).

Each function returns a `DQCheckResult` from `dq.framework`; persist them with
`write_audit_results` and enforce hard gates with `enforce_dq_gate`.

Value checks: `check_unique_key`, `check_zero_null_eur`, `check_value_range`.
Batch checks: `check_non_empty_partition`, `check_quarantine_ratio`, `check_no_silent_loss`.
Structure checks: `check_expected_columns`, `check_scd2_no_overlaps`.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, _parse_batch_date

logger = logging.getLogger(__name__)

_SEVERITIES = ("ERROR", "WARN")


def _status(failed: bool, severity: str) -> str:
    if not failed:
        return "PASS"
    return "WARN" if severity.upper() == "WARN" else "FAIL"


def _result(
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    check_name: str,
    severity: str,
    failed: bool,
    failed_count: int,
    total_count: int,
) -> DQCheckResult:
    # A typo like "EROR" would record FAIL but slip past enforce_dq_gate (ERROR only).
    if severity.upper() not in _SEVERITIES:
        raise ValueError(f"severity must be one of {_SEVERITIES}, got {severity!r}")
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name=check_name,
        severity=severity.upper(),
        status=_status(failed, severity),
        failed_count=int(failed_count),
        total_count=int(total_count),
        checked_at=datetime.now(timezone.utc),
    )


def check_unique_key(
    df: DataFrame,
    key_columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify uniqueness of a primary/composite key; failed_count = surplus duplicate rows."""
    keys = list(key_columns)
    total = df.count()
    surplus = total - df.select(*keys).distinct().count()
    return _result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=f"unique_{'_'.join(keys)}",
        severity=severity,
        failed=surplus > 0,
        failed_count=surplus,
        total_count=total,
    )


def check_non_empty_partition(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    allow_weekends_empty: bool = False,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify a mandatory partition has >0 rows.

    With `allow_weekends_empty=True` (fx_rates) zero rows are fine on Saturday and Sunday,
    but still a failure on a weekday.
    """
    total = df.count()
    is_weekend = _parse_batch_date(batch_date).weekday() >= 5
    failed = total == 0 and not (allow_weekends_empty and is_weekend)
    return _result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name="non_empty_partition",
        severity=severity,
        failed=failed,
        failed_count=int(failed),
        total_count=total,
    )


def check_scd2_no_overlaps(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify half-open `[valid_from, valid_to)` versions of one employee never overlap.

    Our convention (docs/architecture.md): `valid_to` is exclusive and NULL means "still
    valid". So `valid_to == next valid_from` is correct, and an open version followed by
    another version is an overlap. failed_count = number of offending versions.
    """
    history = Window.partitionBy("emp_id").orderBy("valid_from", F.col("valid_to").asc_nulls_last())
    checked = df.withColumn("_version", F.row_number().over(history)).withColumn(
        "_previous_valid_to", F.lag("valid_to").over(history)
    )
    overlaps_previous = (F.col("_version") > 1) & (
        F.col("_previous_valid_to").isNull() | (F.col("valid_from") < F.col("_previous_valid_to"))
    )
    empty_interval = F.col("valid_to").isNotNull() & (F.col("valid_to") <= F.col("valid_from"))
    failed_count = checked.filter(
        F.col("valid_from").isNull() | empty_interval | overlaps_previous
    ).count()
    return _result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name="scd2_no_overlaps",
        severity=severity,
        failed=failed_count > 0,
        failed_count=failed_count,
        total_count=df.count(),
    )


def check_zero_null_eur(
    df: DataFrame,
    eur_column: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify zero NULL EUR amounts after FX conversion (invoices & expenses)."""
    counts = df.agg(
        F.count(F.lit(1)).alias("total"),
        F.sum(F.when(F.col(eur_column).isNull(), 1).otherwise(0)).alias("nulls"),
    ).first()
    nulls = counts["nulls"] or 0
    return _result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=f"zero_null_{eur_column}",
        severity=severity,
        failed=nulls > 0,
        failed_count=nulls,
        total_count=counts["total"],
    )


def check_quarantine_ratio(
    valid_count: int,
    quarantined_count: int,
    *,
    max_ratio: float = 0.08,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str,
    severity: str = "WARN",
    check_name: str = "quarantine_ratio",
) -> DQCheckResult:
    """Flag when quarantined_count / (valid_count + quarantined_count) > max_ratio.

    Also reusable for other rate metrics (e.g. orphan rate, duplicate rate) via `check_name`.
    """
    total = valid_count + quarantined_count
    ratio = quarantined_count / total if total else 0.0
    return _result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=check_name,
        severity=severity,
        failed=ratio > max_ratio,
        failed_count=quarantined_count,
        total_count=total,
    )


def check_expected_columns(
    df: DataFrame,
    expected_columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify all columns required by the specification exist; extra columns are allowed."""
    missing = sorted(set(expected_columns) - set(df.columns))
    if missing:
        logger.warning("%s.%s is missing columns: %s", layer, table_name, ", ".join(missing))
    return _result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name="expected_columns",
        severity=severity,
        failed=bool(missing),
        failed_count=len(missing),
        total_count=len(set(expected_columns)),
    )


def check_value_range(
    df: DataFrame,
    column_name: str,
    *,
    min_value: float | None = None,
    max_value: float | None = None,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify non-NULL values lie in `[min_value, max_value]` (NULLs belong to not_null checks)."""
    outside = F.lit(False)
    if min_value is not None:
        outside = outside | (F.col(column_name) < min_value)
    if max_value is not None:
        outside = outside | (F.col(column_name) > max_value)
    failed_count = df.filter(outside).count()
    return _result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=f"range_{column_name}",
        severity=severity,
        failed=failed_count > 0,
        failed_count=failed_count,
        total_count=df.count(),
    )


def check_no_silent_loss(
    bronze_df: DataFrame,
    silver_df: DataFrame,
    quarantine_df: DataFrame,
    key_column: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify every Bronze key of the day ended up in Silver or in quarantine.

    Compares distinct keys, so removed duplicates are not reported as a loss.
    """

    def keys(df: DataFrame) -> DataFrame:
        return df.select(F.trim(F.col(key_column)).alias("key")).filter("key <> ''").distinct()

    bronze_keys = keys(bronze_df)
    lost = bronze_keys.join(keys(silver_df).unionByName(keys(quarantine_df)), "key", "left_anti")
    failed_count = lost.count()
    return _result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name="no_silent_loss",
        severity=severity,
        failed=failed_count > 0,
        failed_count=failed_count,
        total_count=bronze_keys.count(),
    )
