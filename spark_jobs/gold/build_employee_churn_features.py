"""Gold: leak-free ML feature table `gold_employee_churn_features` (one row per `emp_id`).

Population: employees active on the cut date (day 17, 2026-01-17). Every feature uses data
dated on or before the cut. Only the target looks forward: `churned_within_quarter` = 1 if the
employee is terminated within the following 90 days. While the data does not yet cover the whole
horizon, employees who have not left get a NULL target (unknown), not 0.
"""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.gold.common import read_silver, run_cli, silver_exists, write_gold

CUT_DATE = date(2026, 1, 17)
HORIZON_DAYS = 90
DRIVERS = [f"Q{n:02d}" for n in range(2, 11)]


def build_churn_features(
    employees: DataFrame,
    timesheets: DataFrame,
    responses: DataFrame,
    answers: DataFrame,
    *,
    cut_date: date = CUT_DATE,
    horizon_days: int = HORIZON_DAYS,
) -> DataFrame:
    cut = F.lit(cut_date)
    horizon_end = cut_date + timedelta(days=horizon_days)

    active = employees.filter(
        (F.col("valid_from") <= cut)
        & (F.col("valid_to").isNull() | (cut < F.col("valid_to")))
        & F.col("is_active")
    )
    peers = active.groupBy("department", "seniority_level").agg(
        F.median("hourly_rate_eur").alias("_peer_median")
    )

    daily = (
        timesheets.filter(F.col("work_date") <= cut)
        .groupBy("emp_id", "work_date")
        .agg(F.sum("hours").alias("hours"))
    )
    work = daily.groupBy("emp_id").agg(
        F.avg("hours").alias("early_avg_daily_hours"),
        F.sum(F.when(F.dayofweek("work_date").isin(1, 7), 1).otherwise(0)).alias(
            "early_weekend_work_count"
        ),
    )

    wave1 = (
        responses.filter((F.col("survey_wave") == 1) & F.col("enps_score").isNotNull())
        .groupBy("emp_id")
        .agg(
            F.max_by("survey_id", F.struct("submitted_at", "survey_id")).alias("_survey_id"),
            F.max_by("enps_score", F.struct("submitted_at", "survey_id")).alias("enps_score"),
        )
    )
    scores = answers.groupBy(F.col("survey_id").alias("_survey_id")).agg(
        *[
            F.max(F.when(F.col("question_id") == q, F.col("numeric_score"))).alias(
                f"wave1_{q.lower()}"
            )
            for q in DRIVERS
        ]
    )

    leavers = (
        employees.filter(F.col("termination_date") > cut)
        .groupBy("emp_id")
        .agg(F.min("termination_date").alias("_left_on"))
    )
    observed_until = employees.agg(
        F.max("snapshot_date").alias("a"), F.max("valid_from").alias("b")
    ).select(F.greatest("a", "b").alias("_observed_until"))

    return (
        active.join(peers, ["department", "seniority_level"], "left")
        .join(work, "emp_id", "left")
        .join(wave1, "emp_id", "left")
        .join(scores, "_survey_id", "left")
        .join(leavers, "emp_id", "left")
        .crossJoin(observed_until)
        .withColumn(
            "compa_ratio",
            F.when(F.col("_peer_median") != 0, F.col("hourly_rate_eur") / F.col("_peer_median")),
        )
        .withColumn("tenure_years", F.datediff(cut, "hire_date") / F.lit(365.25))
        .withColumn(
            "months_since_promotion",
            F.floor(F.months_between(cut, "last_promotion_date")),
        )
        .fillna(0, ["early_weekend_work_count"])
        .withColumn(
            "churned_within_quarter",
            F.when(F.col("_left_on") <= F.lit(horizon_end), 1).when(
                F.col("_observed_until") >= F.lit(horizon_end), 0
            ),
        )
        .withColumn("snapshot_cut_date", cut)
        .select(
            "emp_id",
            "snapshot_cut_date",
            "department",
            "seniority_level",
            "hourly_rate_eur",
            "compa_ratio",
            "tenure_years",
            "months_since_promotion",
            "work_mode",
            "distance_km",
            "manager_id",
            "early_avg_daily_hours",
            "early_weekend_work_count",
            "enps_score",
            *[f"wave1_{q.lower()}" for q in DRIVERS],
            "churned_within_quarter",
        )
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    if date.fromisoformat(batch_date) < CUT_DATE:
        print(f"No churn snapshot before {CUT_DATE}; skipping batch_date={batch_date}")
        return
    if not silver_exists(spark, lakehouse_root, "silver_survey_responses", "silver_survey_answers"):
        print(f"No Silver survey tables yet; skipping batch_date={batch_date}")
        return
    features = build_churn_features(
        read_silver(spark, lakehouse_root, "silver_employees_scd2"),
        read_silver(spark, lakehouse_root, "silver_timesheets"),
        read_silver(spark, lakehouse_root, "silver_survey_responses"),
        read_silver(spark, lakehouse_root, "silver_survey_answers"),
    )
    write_gold(features, lakehouse_root, "gold_employee_churn_features")


if __name__ == "__main__":
    run_cli("gold-employee-churn-features", "Build gold_employee_churn_features.", run)
