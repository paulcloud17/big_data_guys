"""PySpark tests for the Gold transformations on small hand-made Silver inputs."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from spark_jobs.gold.build_department_finance import build_department_finance
from spark_jobs.gold.build_employee_churn_features import build_churn_features
from spark_jobs.gold.build_hr_enps_analytics import build_hr_enps_analytics
from spark_jobs.gold.build_project_profitability import (
    build_project_profitability,
    build_project_summary,
)

EMPLOYEE_SCHEMA = (
    "emp_id string, department string, seniority_level string, work_mode string, "
    "hourly_rate_eur double, hire_date date, last_promotion_date date, distance_km double, "
    "manager_id string, is_active boolean, termination_date date, churn_type string, "
    "snapshot_date date, valid_from date, valid_to date"
)


def _employee(emp_id, rate, valid_from, valid_to=None, left_on=None):
    return (
        emp_id,
        "Data",
        "Mid",
        "Remote",
        rate,
        date(2024, 1, 1),
        date(2025, 1, 1),
        5.0,
        None,
        left_on is None,
        left_on,
        "voluntary" if left_on else None,
        valid_from,
        valid_from,
        valid_to,
    )


@pytest.fixture()
def employees(spark):
    return spark.createDataFrame(
        [
            _employee("E1", 50.0, date(2026, 1, 1), date(2026, 1, 3)),
            _employee("E1", 60.0, date(2026, 1, 3)),
            _employee("E2", 40.0, date(2026, 1, 1), date(2026, 2, 1)),
            _employee("E2", 40.0, date(2026, 2, 1), left_on=date(2026, 2, 1)),
        ],
        EMPLOYEE_SCHEMA,
    )


@pytest.fixture()
def timesheets(spark):
    return spark.createDataFrame(
        [("E1", "P1", date(2026, 1, 2), 8.0), ("E1", "P1", date(2026, 1, 3), 8.0)],
        "emp_id string, project_id string, work_date date, hours double",
    )


@pytest.fixture()
def responses(spark):
    return spark.createDataFrame(
        [
            ("S1", "E1", datetime(2026, 1, 9, 10), 10, 1),
            ("S2", "E2", datetime(2026, 1, 10, 10), 3, 1),
        ],
        "survey_id string, emp_id string, submitted_at timestamp, enps_score int, survey_wave int",
    )


@pytest.fixture()
def answers(spark):
    return spark.createDataFrame(
        [("S1", "Q02", 4), ("S2", "Q02", 2)],
        "survey_id string, question_id string, numeric_score int",
    )


def test_profitability_uses_point_in_time_rate(spark, employees, timesheets):
    invoices = spark.createDataFrame(
        [("P1", date(2026, 1, 5), 2000.0, False), ("P1", date(2026, 1, 6), -200.0, True)],
        "project_id string, issued_date date, amount_eur double, is_credit_note boolean",
    )
    projects = spark.createDataFrame(
        [("P1", "C1", "Active", 8800.0)],
        "project_id string, client_id string, status string, budget_eur double",
    )
    row = build_project_profitability(invoices, timesheets, employees, projects).first()

    assert row["invoiced_revenue_eur"] == 2000.0
    assert row["credit_notes_eur"] == -200.0
    assert row["net_revenue_eur"] == 1800.0
    assert row["labor_cost_eur"] == 8 * 50.0 + 8 * 60.0
    assert row["gross_margin_eur"] == 920.0
    assert row["budget_utilization_pct"] == pytest.approx(10.0)


def test_project_summary_sums_all_months(spark, employees, timesheets):
    invoices = spark.createDataFrame(
        [
            ("P1", date(2026, 1, 5), 1000.0, False),
            ("P1", date(2026, 2, 5), 500.0, False),
        ],
        "project_id string, issued_date date, amount_eur double, is_credit_note boolean",
    )
    projects = spark.createDataFrame(
        [("P1", "C1", "Active", 8800.0)],
        "project_id string, client_id string, status string, budget_eur double",
    )
    monthly = build_project_profitability(invoices, timesheets, employees, projects)
    row = build_project_summary(monthly).first()

    assert monthly.count() == 2
    assert row["net_revenue_eur"] == 1500.0
    assert row["labor_cost_eur"] == 880.0


def test_profitability_margin_pct_is_null_without_revenue(spark, employees, timesheets):
    invoices = spark.createDataFrame(
        [], "project_id string, issued_date date, amount_eur double, is_credit_note boolean"
    )
    projects = spark.createDataFrame(
        [("P1", "C1", "Active", 0.0)],
        "project_id string, client_id string, status string, budget_eur double",
    )
    row = build_project_profitability(invoices, timesheets, employees, projects).first()

    assert row["gross_margin_pct"] is None
    assert row["budget_utilization_pct"] is None


def test_department_finance_headcount_and_utilization(spark, employees, timesheets):
    expenses = spark.createDataFrame(
        [("Data", "Training", date(2026, 1, 2), 100.0)],
        "department string, category string, expense_date date, amount_eur double",
    )
    row = build_department_finance(expenses, timesheets, employees).first()

    # As of 2026-01-03: weekdays 1st and 2nd, two active employees.
    assert row["headcount"] == 2
    assert row["capacity_hours"] == 32
    assert row["billable_utilization_pct"] == pytest.approx(50.0)


def test_enps_and_attrition(employees, responses, answers):
    row = build_hr_enps_analytics(responses, answers, employees).first()

    assert row["survey_wave"] == 1
    assert row["respondent_count"] == 2
    assert row["enps_score"] == 0.0
    assert row["avg_q02"] == 3.0
    assert row["voluntary_attrition_rate"] == 0.5


def test_churn_features_do_not_leak(employees, timesheets, responses, answers):
    features = build_churn_features(employees, timesheets, responses, answers)
    rows = {r["emp_id"]: r for r in features.collect()}

    assert rows["E1"]["hourly_rate_eur"] == 60.0
    assert rows["E1"]["compa_ratio"] == pytest.approx(1.2)
    assert rows["E1"]["early_weekend_work_count"] == 1
    assert rows["E2"]["churned_within_quarter"] == 1
    # The horizon is not fully observed yet, so "has not left" is unknown rather than 0.
    assert rows["E1"]["churned_within_quarter"] is None
