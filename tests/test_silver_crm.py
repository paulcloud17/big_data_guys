"""CRM payload typing, skew strategy and idempotent Delta output."""

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.silver.transform_crm_events import enrich_events, run

DAY = date(2026, 1, 9)
NEXT = date(2026, 1, 10)
VIP = "VIP_CORP_001"
SCHEMA = (
    "event_id STRING, client_id STRING, event_type STRING, timestamp STRING, "
    "payload STRING, _batch_date DATE"
)


def _event(key, kind="api_call", payload=None, day=DAY, client=VIP, timestamp=None):
    if payload is None:
        payload = {"latency_ms": 140, "status_code": 200}
    return (
        key,
        client,
        kind,
        timestamp or f"{day}T08:30:45Z",
        json.dumps(payload),
        day,
    )


def _clients(spark):
    return spark.createDataFrame([(VIP, "Enterprise")], "client_id STRING, tier STRING")


def test_payloads_broadcast_utc_and_quarantine(spark):
    raw = spark.createDataFrame(
        [
            _event("A", timestamp="2026-01-09T10:30:45+02:00"),
            _event("B", "support_ticket", {"ticket_id": "T", "severity": "critical"}),
            _event("C", "contract_renewal", {"arr_delta_eur": -23.45, "probability": 0.3}),
            _event("D", "page_view", {"duration_sec": 12, "device": "mobile", "extra": True}),
            _event("E", "meeting_logged", {"attendees_count": 8, "outcome": "booked"}),
            _event("F", client="UNREGISTERED"),
            _event("G", timestamp="bad-date"),
            _event("H", "unsupported"),
            ("I", VIP, "api_call", "2026-01-09T10:10:00Z", "{bad", DAY),
        ],
        SCHEMA,
    )
    result = enrich_events(raw, _clients(spark))
    assert "BroadcastHashJoin" in result._jdf.queryExecution().executedPlan().toString()
    by_id = {r.event_id: r for r in result.selectExpr("*", "hour(event_ts) AS utc_hour").collect()}
    assert len(by_id) == 9
    assert all(by_id[k].dq_reasons == [] for k in "ABCDE")
    assert by_id["A"].utc_hour == 8
    assert by_id["A"].client_tier == "Enterprise"
    assert by_id["A"].latency_ms == 140.0
    assert by_id["B"].severity == "critical"
    assert by_id["C"].arr_delta_eur == Decimal("-23.45")
    assert by_id["D"].duration_sec == 12
    assert json.loads(by_id["D"].payload_raw)["extra"] is True
    assert by_id["E"].attendees_count == 8
    assert by_id["E"].latency_ms is None
    assert by_id["F"].dq_reasons == ["unknown_client"]
    assert "invalid_timestamp" in by_id["G"].dq_reasons
    assert "unknown_event_type" in by_id["H"].dq_reasons
    assert "invalid_payload" in by_id["I"].dq_reasons


def test_crm_rerun_clears_quarantine_and_preserves_other_days(spark, tmp_path: Path):
    root = str(tmp_path)
    bronze = str(tmp_path / "bronze/crm_events")
    _clients(spark).write.format("delta").save(str(tmp_path / "silver/silver_clients"))

    def replace(rows):
        frame = spark.createDataFrame(rows, SCHEMA)
        frame.write.format("delta").mode("overwrite").save(bronze)

    def read(name):
        return spark.read.format("delta").load(str(tmp_path / name))

    replace([_event("A"), _event("B", client="orphan"), _event("C", day=NEXT)])
    run(spark, str(DAY), root, "initial", end_date=str(NEXT))
    assert read("silver_quarantine/crm_events").first().event_id == "B"
    replace([_event("A"), _event("B")])
    run(spark, str(DAY), root, "corrected")
    assert read("silver_quarantine/crm_events").count() == 0
    assert sorted(r.event_id for r in read("silver/silver_crm_events").collect()) == ["A", "B", "C"]
    replace([_event("A"), _event("A")])
    with pytest.raises(DQGateFailedError, match="unique_event_id"):
        run(spark, str(DAY), root, "duplicate")
    assert read("silver/silver_crm_events").count() == 3
    assert read("dq/dq_audit_results").filter("status = 'FAIL'").count() == 1
