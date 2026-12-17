"""Gold: `gold_department_finance` at grain (department, category, year_month).

Headcount = active employees in the department at month end (or at the latest data date for the
running month). Billable utilization = billable hours / (headcount * weekdays so far * 8 h).
Both are department-month values repeated on each category row: never sum them across categories.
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

HOURS_PER_DAY = 8


def build_department_finance(
    expenses: DataFrame, timesheets: DataFrame, employees: DataFrame
) -> DataFrame:
    spend = (
        expenses.withColumn("year_month", year_month("expense_date"))
        .groupBy("department", "category", "year_month")
        .agg(
            F.sum("amount_eur").alias("total_expense_eur"),
            F.count(F.lit(1)).alias("expense_count"),
        )
    )

    as_of = (
        expenses.select(F.col("expense_date").alias("d"))
        .unionByName(timesheets.select(F.col("work_date").alias("d")))
        .agg(F.max("d").alias("as_of"))
    )
    months = (
        spend.select("year_month")
        .distinct()
        .crossJoin(as_of)
        .withColumn("month_start", F.to_date(F.concat("year_month", F.lit("-01"))))
        .withColumn("month_end", F.least(F.last_day("month_start"), F.col("as_of")))
        .withColumn(
            "weekdays",
            F.size(
                F.filter(
                    F.sequence("month_start", "month_end"),
                    lambda d: ~F.dayofweek(d).isin(1, 7),
                )
            ),
        )
        .select("year_month", "month_end", "weekdays")
    )

    headcount = (
        employees.join(
            F.broadcast(months),
            (F.col("valid_from") <= F.col("month_end"))
            & (F.col("valid_to").isNull() | (F.col("month_end") < F.col("valid_to"))),
        )
        .filter(F.col("is_active"))
        .groupBy("department", "year_month")
        .agg(F.countDistinct("emp_id").alias("headcount"))
    )

    hours = (
        join_employee_versions(
            timesheets.select("emp_id", "work_date", "hours"),
            employees.select("emp_id", "department", "valid_from", "valid_to"),
            "work_date",
        )
        .withColumn("year_month", year_month("work_date"))
        .groupBy("department", "year_month")
        .agg(F.sum("hours").alias("billable_hours"))
    )

    return (
        spend.join(headcount, ["department", "year_month"], "left")
        .join(hours, ["department", "year_month"], "left")
        .join(F.broadcast(months.select("year_month", "weekdays")), "year_month", "left")
        .fillna(0, ["headcount"])
        .fillna(0.0, ["billable_hours"])
        .withColumn("capacity_hours", F.col("headcount") * F.col("weekdays") * HOURS_PER_DAY)
        .withColumn(
            "billable_utilization_pct",
            safe_pct(F.col("billable_hours"), F.col("capacity_hours")),
        )
        .drop("weekdays")
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    mart = build_department_finance(
        read_silver(spark, lakehouse_root, "silver_expenses"),
        read_silver(spark, lakehouse_root, "silver_timesheets"),
        read_silver(spark, lakehouse_root, "silver_employees_scd2"),
    )
    write_gold(mart, lakehouse_root, "gold_department_finance")


if __name__ == "__main__":
    run_cli("gold-department-finance", "Build gold_department_finance.", run)
