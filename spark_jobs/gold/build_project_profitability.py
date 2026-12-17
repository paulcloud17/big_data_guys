"""Gold: `gold_project_profitability` at grain (project_id, year_month).

Net revenue = invoices + credit notes (credit notes are negative). Labor cost prices every
timesheet row with the hourly rate valid on its `work_date` (half-open SCD2 interval).
`gold_project_summary` is the overall view: one row per project, summed over months.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.gold.common import (
    join_employee_versions,
    read_silver,
    run_cli,
    safe_pct,
    write_gold,
    year_month,
)

AMOUNTS = (
    "invoiced_revenue_eur",
    "credit_notes_eur",
    "net_revenue_eur",
    "billable_hours",
    "labor_cost_eur",
    "unpriced_hours",
)


def build_project_profitability(
    invoices: DataFrame, timesheets: DataFrame, employees: DataFrame, projects: DataFrame
) -> DataFrame:
    amount = F.col("amount_eur")
    revenue = (
        invoices.withColumn("year_month", year_month("issued_date"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum(F.when(~F.col("is_credit_note"), amount).otherwise(0.0)).alias(
                "invoiced_revenue_eur"
            ),
            F.sum(F.when(F.col("is_credit_note"), amount).otherwise(0.0)).alias("credit_notes_eur"),
            F.sum(amount).alias("net_revenue_eur"),
        )
    )
    priced = join_employee_versions(
        timesheets.select("emp_id", "project_id", "work_date", "hours"),
        employees.select("emp_id", "hourly_rate_eur", "valid_from", "valid_to"),
        "work_date",
    )
    labor = (
        priced.withColumn("year_month", year_month("work_date"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum("hours").alias("billable_hours"),
            F.sum(F.col("hours") * F.col("hourly_rate_eur")).alias("labor_cost_eur"),
            # Hours without a matching employee version are shown, not silently priced at 0.
            F.sum(F.when(F.col("hourly_rate_eur").isNull(), F.col("hours")).otherwise(0.0)).alias(
                "unpriced_hours"
            ),
        )
    )
    monthly = revenue.join(labor, ["project_id", "year_month"], "full").fillna(0.0, list(AMOUNTS))
    project_info = F.broadcast(projects.select("project_id", "client_id", "status", "budget_eur"))
    return (
        monthly.join(project_info, "project_id", "left")
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn(
            "gross_margin_pct", safe_pct(F.col("gross_margin_eur"), F.col("net_revenue_eur"))
        )
        .withColumn(
            "budget_utilization_pct", safe_pct(F.col("labor_cost_eur"), F.col("budget_eur"))
        )
    )


def build_project_summary(monthly: DataFrame) -> DataFrame:
    """Overall view: one row per project, summed over all months."""
    totals = monthly.groupBy("project_id", "client_id", "status", "budget_eur").agg(
        *[F.sum(c).alias(c) for c in AMOUNTS]
    )
    return (
        totals.withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn(
            "gross_margin_pct", safe_pct(F.col("gross_margin_eur"), F.col("net_revenue_eur"))
        )
        .withColumn(
            "budget_utilization_pct", safe_pct(F.col("labor_cost_eur"), F.col("budget_eur"))
        )
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    mart = build_project_profitability(
        read_silver(spark, lakehouse_root, "silver_invoices"),
        read_silver(spark, lakehouse_root, "silver_timesheets"),
        read_silver(spark, lakehouse_root, "silver_employees_scd2"),
        read_silver(spark, lakehouse_root, "silver_projects"),
    )
    write_gold(mart, lakehouse_root, "gold_project_profitability")
    write_gold(build_project_summary(mart), lakehouse_root, "gold_project_summary")


if __name__ == "__main__":
    run_cli("gold-project-profitability", "Build gold_project_profitability.", run)
