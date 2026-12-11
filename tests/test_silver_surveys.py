"""Survey-level and answer-level contracts, including corrections and non-pulse days."""

from datetime import date, datetime
from pathlib import Path

from spark_jobs.silver.transform_surveys import prepare_answers, prepare_responses, run

DAY = date(2026, 1, 9)
NEXT = date(2026, 1, 10)
SCHEMA = (
    "survey_id STRING, emp_id STRING, submitted_at STRING, enps_score INT, overall_comment STRING, "
    "answers ARRAY<STRUCT<question_id:STRING, dimension:STRING, numeric_score:INT, "
    "written_answer:STRING>>, _batch_date DATE, _source_file STRING, _ingested_at TIMESTAMP"
)


def _questions(spark):
    rows = [
        (f"Q{i:02}", f"driver{i}", 0 if i == 1 else 1, 10 if i == 1 else 5, f"Question {i}")
        for i in range(1, 11)
    ]
    return spark.createDataFrame(
        rows,
        "question_id STRING, dimension STRING, scale_min INT, scale_max INT, prompt_text STRING",
    )


def _response(key, score, *, day=DAY, hour=12, second=4, comment="ok"):
    answers = [
        ("Q01", "enps", score, "good"),
        ("Q02", "source dimension", second, comment),
        *((f"Q{i:02}", "other", 3, "ok") for i in range(3, 11)),
    ]
    return (
        key,
        "EMP1",
        f"{day}T{hour:02}:00:00Z",
        score,
        None,
        answers,
        day,
        "batch.jsonl",
        datetime(2026, 1, 20),
    )


def test_deduplication_and_enps_boundaries(spark):
    values = [-1, 0, 6, 7, 8, 9, 10, 11]
    raw = [_response(str(s), s) for s in values] + [_response("7", 9, hour=8)]
    raw += [_response("tie", 4), _response("tie", 10)]

    def categories(data):
        rows = prepare_responses(spark.createDataFrame(data, SCHEMA))
        return {r.survey_id: (r.enps_category, r.enps_score, r._copies) for r in rows.collect()}

    result = categories(raw)
    assert result == categories(list(reversed(raw)))
    assert len(result) == len(values) + 1
    assert result["7"] == ("Passive", 7, 2)
    assert [result[str(s)][0] for s in values] == [
        None,
        "Detractor",
        "Detractor",
        "Passive",
        "Passive",
        "Promoter",
        "Promoter",
        None,
    ]
    assert result["11"][1] is None


def test_catalog_bounds_unknown_questions_and_whitespace(spark):
    row = _response("S1", 8, second=0, comment=" \t\n")
    row[5][2] = ("Q03", "other", 1, None)
    row[5][3] = ("Q04", "other", 5, "  Great  ")
    row[5][4] = ("Q99", "other", 4, "unmapped")
    row[5][5] = ("Q06", "other", None, "")
    row[5][6] = ("Q01", "other", 8, "repeated")
    records = prepare_responses(spark.createDataFrame([row], SCHEMA))
    result = prepare_answers(records, _questions(spark)).collect()
    assert len(result) == 10
    by_id = {r.question_id: r for r in result}
    assert by_id["Q02"].dimension == "driver2"
    assert by_id["Q02"].dq_reasons == ["score_out_of_range"]
    assert by_id["Q02"].has_written_comment is False
    assert by_id["Q03"].written_answer is None
    assert by_id["Q03"].dq_reasons == []
    assert by_id["Q04"].written_answer == "Great"
    assert by_id["Q04"].has_written_comment is True
    assert by_id["Q99"].dq_reasons == ["unknown_question_id"]
    assert by_id["Q06"].dq_reasons == ["missing_numeric_score"]
    assert sum("duplicate_question_id" in r.dq_reasons for r in result) == 2


def test_survey_partitions_idempotency_and_invalid_q01(spark, tmp_path: Path):
    root = str(tmp_path)
    _questions(spark).write.format("delta").save(str(tmp_path / "bronze/survey_questions"))

    def replace(data):
        raw = spark.createDataFrame(data, SCHEMA)
        raw.write.format("delta").mode("overwrite").save(str(tmp_path / "bronze/employee_surveys"))

    def read(name):
        return spark.read.format("delta").load(str(tmp_path / name))

    first = _response("S1", 11, comment="")
    replace([first, first, _response("S2", 7, day=NEXT)])
    run(spark, str(DAY), root, "initial", end_date=str(NEXT))
    run(spark, str(DAY), root, "repeat")
    assert read("silver/silver_survey_responses").count() == 2
    invalid = read("silver/silver_survey_responses").filter("survey_id = 'S1'").first()
    assert invalid.is_valid_enps is False and invalid.enps_category is None
    assert invalid.enps_score is None and invalid.enps_score_raw == 11
    assert read("silver/silver_survey_answers").count() == 19
    assert read("silver_quarantine/survey_answers").first().question_id == "Q01"
    audit = read("dq/dq_audit_results").filter("check_name = 'duplicate_survey_id'")
    assert audit.count() == 2
    assert audit.filter("run_id = 'repeat'").first().failed_count == 1

    replace([_response("S1", 10)])
    run(spark, str(DAY), root, "correction")
    run(spark, "2026-01-01", root, "empty")
    assert read("silver_quarantine/survey_answers").count() == 0
    assert read("silver/silver_survey_answers").count() == 20
    assert read("silver/silver_survey_responses").count() == 2


def test_wave_follows_submission_time(spark):
    late = list(_response("late", 9, day=date(2026, 1, 16), hour=23))
    late[6] = date(2026, 1, 17)  # file delivered the day after the wave ends
    outside = _response("outside", 9, day=date(2026, 3, 1))
    rows = prepare_responses(spark.createDataFrame([tuple(late), outside], SCHEMA)).collect()
    waves = {r.survey_id: r.survey_wave for r in rows}
    assert waves == {"late": 1, "outside": None}


def test_missing_question_catalog(spark, tmp_path: Path):
    root = str(tmp_path)
    surveys = str(tmp_path / "bronze/employee_surveys")
    spark.createDataFrame([], SCHEMA).write.format("delta").save(surveys)
    run(spark, "2026-01-01", root, "no-pulse")  # quiet day: no catalog needed
    assert not (tmp_path / "silver").exists()

    raw = spark.createDataFrame([_response("S1", 9)], SCHEMA)
    raw.write.format("delta").mode("overwrite").save(surveys)
    try:
        run(spark, str(DAY), root, "pulse")
    except FileNotFoundError as error:
        assert "survey_questions" in str(error)
    else:
        raise AssertionError("A pulse day without a question catalog must fail")
