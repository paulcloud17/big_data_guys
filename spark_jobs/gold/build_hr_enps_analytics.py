"""Gold: `gold_hr_enps_analytics` plus the anonymised `gold_hr_survey_comments`.

Survey wave: `survey_wave` as assigned by `silver_survey_responses`.
Attrition rate (fraction 0-1): of the employees active in the group when the wave started, the
share terminated before the next wave started (or up to the latest snapshot for the last wave).
Employee attributes are taken point-in-time from `silver_employees_scd2`.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.gold.common import (
    join_employee_versions,
    read_silver,
    run_cli,
    silver_exists,
    write_gold,
)

GROUP = ["department", "seniority_level", "work_mode"]
GRAIN = [*GROUP, "survey_wave"]
DRIVERS = [f"Q{n:02d}" for n in range(2, 11)]
COUNTS = (
    "respondent_count",
    "promoter_count",
    "detractor_count",
    "headcount_at_wave_start",
    "voluntary_leavers",
    "involuntary_leavers",
)


def with_wave_dates(responses: DataFrame) -> DataFrame:
    """Keep responses that belong to a wave (valid eNPS) and add `submitted_date`."""
    return responses.filter(
        F.col("survey_wave").isNotNull() & F.col("enps_score").isNotNull()
    ).withColumn("submitted_date", F.to_date("submitted_at"))


def _respondents(responses: DataFrame, answers: DataFrame, employees: DataFrame) -> DataFrame:
    """One row per (employee, wave): latest submission, its driver scores and attributes."""
    latest = Window.partitionBy("emp_id", "survey_wave").orderBy(
        F.col("submitted_at").desc(), F.col("survey_id").asc()
    )
    one_each = (
        with_wave_dates(responses)
        .withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .select("survey_id", "emp_id", "survey_wave", "submitted_date", "enps_score")
    )
    scores = answers.groupBy("survey_id").agg(
        *[
            F.avg(F.when(F.col("question_id") == q, F.col("numeric_score"))).alias(q.lower())
            for q in DRIVERS
        ]
    )
    return join_employee_versions(
        one_each.join(scores, "survey_id", "left"),
        employees.select("emp_id", *GROUP, "valid_from", "valid_to"),
        "submitted_date",
    ).fillna("Unknown", GROUP)


def _attrition(responses: DataFrame, employees: DataFrame) -> DataFrame:
    starts = (
        with_wave_dates(responses)
        .groupBy("survey_wave")
        .agg(F.min("submitted_date").alias("wave_start"))
    )
    as_of = employees.agg(F.max("snapshot_date").alias("a"), F.max("valid_from").alias("b")).select(
        F.greatest("a", "b").alias("as_of")
    )
    windows = (
        starts.withColumn("next_start", F.lead("wave_start").over(Window.orderBy("wave_start")))
        .crossJoin(as_of)
        .withColumn("window_end", F.coalesce("next_start", F.date_add("as_of", 1)))
        .select("survey_wave", "wave_start", "window_end")
    )
    population = employees.join(
        F.broadcast(windows),
        (F.col("valid_from") <= F.col("wave_start"))
        & (F.col("valid_to").isNull() | (F.col("wave_start") < F.col("valid_to"))),
    ).filter(F.col("is_active"))

    leavers = (
        employees.filter(F.col("termination_date").isNotNull())
        .groupBy("emp_id")
        .agg(
            F.min("termination_date").alias("left_on"),
            F.max("churn_type").alias("left_type"),
        )
    )
    in_window = (F.col("left_on") >= F.col("wave_start")) & (F.col("left_on") < F.col("window_end"))
    return (
        population.join(leavers, "emp_id", "left")
        .fillna("Unknown", GROUP)
        .groupBy(*GRAIN)
        .agg(
            F.countDistinct("emp_id").alias("headcount_at_wave_start"),
            F.sum(F.when(in_window & (F.col("left_type") == "voluntary"), 1).otherwise(0)).alias(
                "voluntary_leavers"
            ),
            F.sum(F.when(in_window & (F.col("left_type") == "involuntary"), 1).otherwise(0)).alias(
                "involuntary_leavers"
            ),
        )
    )


def build_hr_enps_analytics(
    responses: DataFrame, answers: DataFrame, employees: DataFrame
) -> DataFrame:
    survey = (
        _respondents(responses, answers, employees)
        .groupBy(*GRAIN)
        .agg(
            F.count(F.lit(1)).alias("respondent_count"),
            F.sum(F.when(F.col("enps_score") >= 9, 1).otherwise(0)).alias("promoter_count"),
            F.sum(F.when(F.col("enps_score") <= 6, 1).otherwise(0)).alias("detractor_count"),
            *[F.avg(q.lower()).alias(f"avg_{q.lower()}") for q in DRIVERS],
        )
    )
    respondents = F.col("respondent_count")
    headcount = F.col("headcount_at_wave_start")
    return (
        survey.join(_attrition(responses, employees), GRAIN, "full")
        .fillna(0, list(COUNTS))
        .withColumn(
            "enps_score",
            F.when(
                respondents > 0,
                (F.col("promoter_count") - F.col("detractor_count")) / respondents * 100,
            ),
        )
        .withColumn(
            "voluntary_attrition_rate",
            F.when(headcount > 0, F.col("voluntary_leavers") / headcount),
        )
        .withColumn(
            "involuntary_attrition_rate",
            F.when(headcount > 0, F.col("involuntary_leavers") / headcount),
        )
    )


def build_survey_comments(
    responses: DataFrame, answers: DataFrame, employees: DataFrame
) -> DataFrame:
    """Written answers with group attributes only (no `emp_id`), for the dashboard."""
    context = join_employee_versions(
        with_wave_dates(responses).select("survey_id", "emp_id", "survey_wave", "submitted_date"),
        employees.select("emp_id", *GROUP, "valid_from", "valid_to"),
        "submitted_date",
    ).drop("emp_id", "submitted_date")
    return (
        answers.filter(F.length(F.trim("written_answer")) > 0)
        .select("survey_id", "question_id", "dimension", "numeric_score", "written_answer")
        .join(context, "survey_id")
        .fillna("Unknown", GROUP)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    if not silver_exists(spark, lakehouse_root, "silver_survey_responses", "silver_survey_answers"):
        # Surveys arrive in pulse waves; before the first one Silver has nothing to read.
        print(f"No Silver survey tables yet; skipping batch_date={batch_date}")
        return
    responses = read_silver(spark, lakehouse_root, "silver_survey_responses")
    answers = read_silver(spark, lakehouse_root, "silver_survey_answers")
    employees = read_silver(spark, lakehouse_root, "silver_employees_scd2")
    write_gold(
        build_hr_enps_analytics(responses, answers, employees),
        lakehouse_root,
        "gold_hr_enps_analytics",
    )
    write_gold(
        build_survey_comments(responses, answers, employees),
        lakehouse_root,
        "gold_hr_survey_comments",
    )


if __name__ == "__main__":
    run_cli("gold-hr-enps-analytics", "Build gold_hr_enps_analytics.", run)
