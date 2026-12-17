"""Gold DQ gate: expected columns, unique grain and plausible KPI values of the five marts.

The contract (grain and columns) follows Section 4.2.C of `docs/STUDENT_ASSIGNMENT.md`.
A mart that does not exist yet is logged as WARN. This cannot hide a broken job: a Gold job
that fails stops the DAG before this gate is reached.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import SparkSession

from dq.checks import (
    check_expected_columns,
    check_non_empty_partition,
    check_unique_key,
    check_value_range,
)
from dq.framework import DQCheckResult, check_not_null
from dq.gate import Gate, run_from_command_line


@dataclass(frozen=True)
class Mart:
    grain: tuple[str, ...]
    metrics: tuple[str, ...]
    ranges: dict[str, tuple[float | None, float | None]] = field(default_factory=dict)
    may_be_empty: bool = False


MARTS = {
    "gold_project_profitability": Mart(
        grain=("project_id", "year_month"),
        metrics=(
            "invoiced_revenue_eur",
            "credit_notes_eur",
            "net_revenue_eur",
            "billable_hours",
            "labor_cost_eur",
            "gross_margin_eur",
            "gross_margin_pct",
            "budget_utilization_pct",
        ),
        ranges={
            "credit_notes_eur": (None, 0),
            "billable_hours": (0, None),
            "labor_cost_eur": (0, None),
        },
    ),
    "gold_department_finance": Mart(
        grain=("department", "category", "year_month"),
        metrics=("total_expense_eur", "expense_count"),
        ranges={"total_expense_eur": (0, None), "expense_count": (0, None)},
    ),
    "gold_client_engagement": Mart(
        grain=("client_id", "client_tier", "event_type", "event_date"),
        metrics=(
            "event_count",
            "avg_api_latency_ms",
            "critical_ticket_count",
            "pipeline_arr_delta_eur",
        ),
        ranges={"event_count": (1, None), "avg_api_latency_ms": (0, None)},
    ),
    "gold_hr_enps_analytics": Mart(
        grain=("department", "seniority_level", "work_mode", "survey_wave"),
        metrics=(
            "respondent_count",
            "enps_score",
            "voluntary_attrition_rate",
            "involuntary_attrition_rate",
        ),
        ranges={"enps_score": (-100, 100), "respondent_count": (0, None)},
        may_be_empty=True,  # no survey before the first wave (2026-01-09)
    ),
    "gold_employee_churn_features": Mart(
        grain=("emp_id",),
        metrics=(
            "compa_ratio",
            "tenure_years",
            "months_since_promotion",
            "work_mode",
            "distance_km",
            "manager_id",
            "enps_score",
            "churned_within_quarter",
        ),
        ranges={"compa_ratio": (0, None), "churned_within_quarter": (0, 1)},
        may_be_empty=True,  # the snapshot is cut at day 17
    ),
}


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> list[DQCheckResult]:
    gate = Gate(spark, "gold", batch_date, lakehouse_root, run_id)

    for name, mart in MARTS.items():
        if not gate.exists("gold", name):
            nothing = spark.createDataFrame([], "missing STRING")
            gate.check(check_non_empty_partition, nothing, table=name, severity="WARN")
            continue
        df = gate.table("gold", name)
        required = (*mart.grain, *mart.metrics)
        gate.check(check_expected_columns, df, required, table=name)
        if not set(required) <= set(df.columns):
            continue  # already an ERROR; the checks below would only crash on missing columns
        gate.check(
            check_non_empty_partition,
            df,
            table=name,
            severity="WARN" if mart.may_be_empty else "ERROR",
        )
        gate.check(check_not_null, df, mart.grain[0], table=name)
        gate.check(check_unique_key, df, list(mart.grain), table=name)
        for column, (low, high) in mart.ranges.items():
            gate.check(check_value_range, df, column, min_value=low, max_value=high, table=name)

    return gate.finish()


if __name__ == "__main__":
    run_from_command_line(run, "dq-gold-gate")
