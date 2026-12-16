import json
from datetime import date

import pytest

from spark_jobs.bronze.ingest_crm_surveys import run


def test_daily_crm_and_intermittent_surveys(spark, tmp_path):
    landing = tmp_path / "landing"
    lakehouse = tmp_path / "lakehouse"
    quiet_day = "2026-01-08"
    pulse_day = "2026-01-09"

    def drop(dataset, day, records):
        path = landing / dataset / f"date={day}" / "part-000.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(json.dumps(row) + "\n" for row in records))

    def read(dataset):
        return spark.read.format("delta").load(str(lakehouse / "bronze" / dataset))

    def ingest(day):
        run(spark, day, str(landing), str(lakehouse))

    visit = {"event_id": "v", "event_type": "page_view", "payload": {"url": "/"}}
    ticket = {"event_id": "t", "event_type": "support_ticket", "payload": {"tags": ["a", "b"]}}
    answer = {
        "question_id": "Q01",
        "dimension": "engagement",
        "numeric_score": -1,
        "written_answer": None,
    }
    survey = {"survey_id": "s", "emp_id": "e", "enps_score": -1, "answers": [answer]}
    drop("crm_events", quiet_day, [visit, visit])
    ingest(quiet_day)
    assert read("employee_surveys").count() == 0
    drop("crm_events", pulse_day, [ticket])
    drop("employee_surveys", pulse_day, [survey, survey])
    ingest(pulse_day)
    ingest(pulse_day)

    events = read("crm_events").orderBy("event_id").collect()
    assert [row.event_id for row in events] == ["t", "v", "v"]
    assert [json.loads(row.payload) for row in events] == [
        ticket["payload"],
        visit["payload"],
        visit["payload"],
    ]
    surveys = read("employee_surveys").collect()
    assert len(surveys) == 2
    for row in surveys:
        assert row.answers[0].asDict() == answer
        assert row.enps_score == -1
    expected_rows = [
        ("crm_events", events[0], pulse_day),
        ("crm_events", events[1], quiet_day),
        ("crm_events", events[2], quiet_day),
        *[("employee_surveys", row, pulse_day) for row in surveys],
    ]
    for dataset, row, day in expected_rows:
        assert row._batch_date == date.fromisoformat(day)
        assert row._ingested_at is not None
        expected_path = (landing / dataset / f"date={day}" / "part-000.jsonl").resolve()
        assert row._source_file in {
            expected_path.as_uri(),
            f"file://{expected_path.as_posix()}",
            expected_path.as_posix(),
        }

    # A corrected daily input replaces old values; an off-wave retry preserves the pulse.
    drop("crm_events", pulse_day, [visit])
    ingest(pulse_day)
    ingest(quiet_day)
    assert [r.event_id for r in read("crm_events").collect()] == ["v"] * 3
    assert read("employee_surveys").count() == 2

    # Missing an expected pulse must not erase the previously verified survey batch.
    (landing / "employee_surveys" / f"date={pulse_day}" / "part-000.jsonl").unlink()
    with pytest.raises(FileNotFoundError, match="Missing scheduled survey"):
        ingest(pulse_day)
    assert read("employee_surveys").count() == 2
