"""Tests for dashboard KPI math and a render smoke test (no Spark needed)."""

from __future__ import annotations

from datetime import date, datetime

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from reporting import crm, db, metrics

HR = pd.DataFrame(
    {
        "department": ["Data", "Sales"],
        "seniority_level": ["Mid", "Mid"],
        "work_mode": ["Remote", "Onsite"],
        "survey_wave": [1, 1],
        "respondent_count": [10, 2],
        "promoter_count": [5, 0],
        "detractor_count": [1, 2],
        "headcount_at_wave_start": [20, 4],
        "voluntary_leavers": [1, 1],
        "involuntary_leavers": [0, 0],
        **{f"avg_q{n:02d}": [4.0, 1.0] for n in range(2, 11)},
    }
)

TABLES = {
    "gold/gold_project_profitability": pd.DataFrame(
        {
            "project_id": ["P1"],
            "year_month": ["2026-01"],
            "net_revenue_eur": [100.0],
            "credit_notes_eur": [-5.0],
            "labor_cost_eur": [40.0],
            "gross_margin_eur": [60.0],
            "budget_eur": [1000.0],
        }
    ),
    "gold/gold_department_finance": pd.DataFrame(
        {
            "department": ["Data"],
            "category": ["Training"],
            "year_month": ["2026-01"],
            "total_expense_eur": [10.0],
            "headcount": [3],
            "billable_utilization_pct": [50.0],
        }
    ),
    "gold/gold_hr_enps_analytics": HR,
    "gold/gold_employee_churn_features": pd.DataFrame(
        {"emp_id": ["E1", "E2"], "compa_ratio": [0.8, 1.2], "churned_within_quarter": [1, 0]}
    ),
    "gold/gold_hr_survey_comments": pd.DataFrame(
        {
            "survey_wave": [1],
            "department": ["Data"],
            "dimension": ["recognition"],
            "numeric_score": [4],
            "written_answer": ["Fine."],
        }
    ),
    "gold/gold_client_engagement": pd.DataFrame(
        {
            "client_id": ["VIP_CORP_001", "C2"],
            "client_tier": ["Enterprise", "Gold"],
            "event_type": ["api_call", "api_call"],
            "event_date": [date(2026, 1, 1)] * 2,
            "event_count": [3, 1],
            "avg_api_latency_ms": [100.0, 500.0],
            "api_latency_count": [3, 1],
            "critical_ticket_count": [0, 0],
        }
    ),
    "dq/dq_daily_row_counts": pd.DataFrame(
        {
            "batch_date": [date(2026, 1, 1)] * 2,
            "table_name": ["timesheets", "invoices"],
            "ingested_rows": [100, 50],
            "silver_rows": [90, 48],
            "quarantined_rows": [9, 3],
            "duplicates_removed": [1, 0],
        }
    ),
    "dq/dq_audit_results": pd.DataFrame(
        {
            "run_id": ["r1"],
            "batch_date": [date(2026, 1, 1)],
            "layer": ["silver"],
            "table_name": ["silver_invoices"],
            "check_name": ["quarantine_ratio"],
            "status": ["WARN"],
            "failed_count": [9],
            "total_count": [100],
            "checked_at": [datetime(2026, 1, 1, 12)],
        }
    ),
}


def test_enps_is_recomputed_from_counts():
    company = metrics.enps_by(HR, ["survey_wave"])
    assert company["enps_score"].iloc[0] == pytest.approx((5 - 3) / 12 * 100)


def test_weighted_driver_average():
    assert metrics.driver_averages(HR)["average_score"].iloc[0] == pytest.approx(3.5)


def test_rows_vs_quarantined_sums_tables_per_day():
    counts = TABLES["dq/dq_daily_row_counts"]
    out = metrics.rows_vs_quarantined(counts)
    assert out["quarantined_rows"].iloc[0] == 12


def test_ratio_handles_zero_denominator():
    assert metrics.ratio(1, 0) is None


@pytest.mark.parametrize("tables", [TABLES, {}], ids=["with_data", "empty_lakehouse"])
def test_app_renders_without_errors(monkeypatch, tables):
    monkeypatch.setattr(db, "read_delta_table", lambda path, limit=None: tables.get(path))
    monkeypatch.setattr(db, "table_exists", lambda path: False)
    # The CRM tab belongs to its owner (`reporting/crm.py`) and has its own checks.
    monkeypatch.setattr(crm, "render_crm", lambda: None)
    app = AppTest.from_file("../reporting/app.py", default_timeout=60).run()

    assert not app.exception
    assert len(app.tabs) == 5
