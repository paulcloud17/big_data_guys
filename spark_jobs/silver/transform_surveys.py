"""Build Silver survey submissions, answer rows and their date-scoped quarantines."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.silver._crm_enps import Batch, blank, reasons


def prepare_responses(raw: DataFrame) -> DataFrame:
    """Rank submissions before exploding answers. Do not rank by ingestion time."""
    business_fields = F.struct("emp_id", "submitted_at", "enps_score", "overall_comment", "answers")
    rows = (
        raw.withColumn("survey_id", F.trim("survey_id"))
        .withColumn("emp_id", F.trim("emp_id"))
        .withColumn("_tie", F.sha2(F.to_json(business_fields), 256))
        .withColumnRenamed("submitted_at", "submitted_at_raw")
        .withColumn("submitted_at", F.try_to_timestamp("submitted_at_raw"))
        .withColumnRenamed("enps_score", "enps_score_raw")
    )
    by_id = Window.partitionBy("survey_id")
    ranking = by_id.orderBy(
        F.col("submitted_at").desc_nulls_last(), "_tie", "_batch_date", "_source_file"
    )
    # Missing identifiers cannot safely be treated as copies of the same submission.
    copies = F.when(blank("survey_id"), 1).otherwise(F.count("*").over(by_id))
    winners = (
        rows.withColumn("_copies", copies)
        .withColumn("_rank", F.row_number().over(ranking))
        .filter(blank("survey_id") | (F.col("_rank") == 1))
        .drop("_rank", "_tie")
    )
    q01 = F.filter("answers", lambda a: a.question_id == "Q01")
    score = F.col("enps_score_raw")
    one_answer = (F.size(q01) == 1) & (F.get(q01, 0).numeric_score == score)
    matches = one_answer & score.between(0, 10)
    # A bad Q01 must not turn into a detractor or erase the other nine answers.
    return (
        winners.withColumn("is_valid_enps", F.coalesce(matches, F.lit(False)))
        .withColumn("enps_score", F.when(F.col("is_valid_enps"), score))
        .withColumn(
            "enps_category",
            F.when(F.col("enps_score") >= 9, "Promoter")
            .when(F.col("enps_score") >= 7, "Passive")
            .when(F.col("enps_score") >= 0, "Detractor"),
        )
        .withColumn(
            # The wave follows the submission time, so a late-delivered file keeps its wave.
            "survey_wave",
            F.when(F.to_date("submitted_at").between("2026-01-09", "2026-01-16"), 1).when(
                F.to_date("submitted_at").between("2026-02-20", "2026-02-27"), 2
            ),
        )
        .withColumn(
            "dq_reasons",
            reasons(
                (blank("survey_id"), "missing_survey_id"),
                (blank("emp_id"), "missing_emp_id"),
                (F.col("submitted_at").isNull(), "invalid_submitted_at"),
                (F.col("answers").isNull() | (F.size("answers") < 1), "missing_answers"),
            ),
        )
    )


def prepare_answers(responses: DataFrame, questions: DataFrame) -> DataFrame:
    """Keep unknown question IDs visible and use the catalog's inclusive scale bounds."""
    exploded = responses.select(
        "survey_id",
        "emp_id",
        "submitted_at",
        "survey_wave",
        "_batch_date",
        "_source_file",
        "_ingested_at",
        "enps_score_raw",
        F.explode("answers").alias("answer"),
    ).select(
        "*",
        F.trim("answer.question_id").alias("question_id"),
        F.col("answer.dimension").alias("reported_dimension"),
        F.col("answer.numeric_score").alias("numeric_score"),
        F.col("answer.written_answer").alias("written_answer"),
    )
    by_question = Window.partitionBy("survey_id", "question_id")
    catalog = questions.select("question_id", "dimension", "scale_min", "scale_max", "prompt_text")
    joined = (
        exploded.drop("answer")
        .withColumn("_copies", F.count("*").over(by_question))
        .join(F.broadcast(catalog), "question_id", "left")
    )
    score = F.col("numeric_score")
    errors = reasons(
        (blank("question_id"), "missing_question_id"),
        (~blank("question_id") & F.col("scale_min").isNull(), "unknown_question_id"),
        (F.col("_copies") > 1, "duplicate_question_id"),
        (score.isNull(), "missing_numeric_score"),
        (~score.between(F.col("scale_min"), F.col("scale_max")), "score_out_of_range"),
        (
            (F.col("question_id") == "Q01") & ~score.eqNullSafe(F.col("enps_score_raw")),
            "enps_score_mismatch",
        ),
    )
    return (
        joined.withColumn("has_written_comment", ~blank("written_answer"))
        .withColumn(
            "written_answer", F.when(F.col("has_written_comment"), F.trim("written_answer"))
        )
        .withColumn("dq_reasons", errors)
        .drop("_copies")
    )


def _audit(batch: Batch, responses: DataFrame, answers: DataFrame) -> None:
    bad = F.size("dq_reasons") > 0
    response_counts = responses.groupBy("_batch_date").agg(
        F.sum("_copies").alias("raw"),
        F.count("*").alias("n"),
        F.count(F.when(bad, 1)).alias("invalid"),
        F.count(F.when(~bad & ~F.col("is_valid_enps"), 1)).alias("invalid_enps"),
        F.count(F.when(F.size("answers") != 10, 1)).alias("incomplete"),
    )
    answer_counts = answers.groupBy("_batch_date").agg(
        F.count("*").alias("n"),
        F.count(F.when(bad, 1)).alias("invalid"),
        F.count(F.when(~F.col("has_written_comment"), 1)).alias("missing"),
    )
    submissions = {r._batch_date: r for r in response_counts.collect()}
    details = {r._batch_date: r for r in answer_counts.collect()}
    for day in batch.days:
        r = submissions.get(day)
        a = details.get(day)
        # Non-pulse dates are legitimate empty batches, including all holdout dates.
        st, at = "silver_survey_responses", "silver_survey_answers"
        batch.check(day, st, "duplicate_survey_id", r.raw - r.n if r else 0, r.raw if r else 0)
        batch.check(day, st, "quarantined_responses", r.invalid if r else 0, r.n if r else 0)
        batch.check(day, st, "invalid_enps", r.invalid_enps if r else 0, r.n if r else 0)
        batch.check(day, st, "unexpected_answer_count", r.incomplete if r else 0, r.n if r else 0)
        batch.check(day, at, "quarantined_answers", a.invalid if a else 0, a.n if a else 0)
        batch.check(day, at, "missing_written_answer", a.missing if a else 0, a.n if a else 0)
    batch.audit()


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    *,
    end_date: str | None = None,
) -> None:
    batch = Batch(spark, batch_date, lakehouse_root, run_id, end_date)
    raw = batch.read("bronze", "employee_surveys").filter(batch.predicate)
    if not batch.exists("bronze", "survey_questions"):
        # Most days have no pulse survey: do not block the daily DAG on a missing catalog.
        if raw.isEmpty():
            print(f"No survey rows for {batch.predicate}; skipping without a question catalog")
            return
        raise FileNotFoundError(
            "bronze/survey_questions is required to validate survey answers; "
            "run bronze/ingest_reference.py first"
        )
    questions = batch.read("bronze", "survey_questions")
    # Reject an ambiguous lookup before it can multiply responses or overwrite good output.
    metadata = questions.select("question_id", "scale_min", "scale_max").collect()
    if (
        not metadata
        or len({q.question_id for q in metadata}) != len(metadata)
        or any(
            not q.question_id
            or q.scale_min is None
            or q.scale_max is None
            or q.scale_min > q.scale_max
            for q in metadata
        )
    ):
        raise ValueError("Invalid or duplicate survey question metadata")

    responses = prepare_responses(raw).persist()
    valid = responses.filter(F.size("dq_reasons") == 0)
    answers = prepare_answers(valid, questions).persist()
    try:
        _audit(batch, responses, answers)
        batch.write(
            responses.filter(F.size("dq_reasons") > 0).drop("_copies"),
            "silver_quarantine",
            "survey_responses",
        )
        batch.write(
            valid.drop("answers", "dq_reasons", "_copies", "submitted_at_raw"),
            "silver",
            "silver_survey_responses",
        )
        batch.split(answers, "survey_answers")
    finally:
        answers.unpersist()
        responses.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--end-date", help="Last day of an inclusive backfill")
    parser.add_argument("--lakehouse-root")
    parser.add_argument("--run-id")
    args = parser.parse_args()
    session = get_spark_session("silver-transform-surveys")
    try:
        run(session, args.batch_date, args.lakehouse_root, args.run_id, end_date=args.end_date)
    finally:
        session.stop()
