"""Silver DQ gate: checks the tables as published, across jobs, before Gold starts.

Each Silver job already validates its own output. This gate adds what a single job cannot
see: every table is there for this day and no Bronze record disappeared on the way.
Results use the layer name `silver_gate`, because `write_audit_results` replaces all rows
of the same (batch_date, layer, table) and would otherwise erase the results of the jobs.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_no_silent_loss,
    check_non_empty_partition,
    check_scd2_no_overlaps,
    check_unique_key,
    check_zero_null_eur,
)
from dq.framework import DQCheckResult, check_not_null
from dq.gate import Gate, run_from_command_line

# Bronze / quarantine table, Silver table, business key
DAILY_FACTS = (
    ("timesheets", "silver_timesheets", "ts_id"),
    ("invoices", "silver_invoices", "inv_id"),
    ("expenses", "silver_expenses", "exp_id"),
    ("crm_events", "silver_crm_events", "event_id"),
)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> list[DQCheckResult]:
    gate = Gate(spark, "silver_gate", batch_date, lakehouse_root, run_id)

    for name, key in (("silver_clients", "client_id"), ("silver_projects", "project_id")):
        df = gate.table("silver", name)
        gate.check(check_non_empty_partition, df, table=name)
        gate.check(check_not_null, df, key, table=name)
        gate.check(check_unique_key, df, [key], table=name)

    scd2 = gate.table("silver", "silver_employees_scd2")
    name = "silver_employees_scd2"
    gate.check(check_non_empty_partition, scd2, table=name)
    gate.check(check_not_null, scd2, "emp_id", table=name)
    gate.check(check_unique_key, scd2, ["emp_id", "valid_from"], table=name)
    gate.check(check_scd2_no_overlaps, scd2, table=name)

    name = "silver_fx_rates_daily"
    fx = gate.table("silver", name)
    fx_today = fx.filter(F.col("rate_date") == F.to_date(F.lit(batch_date)))
    # Forward-filled, so unlike Bronze it must have rates on weekends too.
    gate.check(check_non_empty_partition, fx_today, table=name)
    gate.check(check_not_null, fx, "rate", table=name)
    gate.check(check_unique_key, fx, ["rate_date", "currency_from", "currency_to"], table=name)

    for source, name, key in DAILY_FACTS:
        df = gate.day("silver", name)
        gate.check(check_non_empty_partition, df, table=name)
        gate.check(check_not_null, df, key, table=name)
        gate.check(check_unique_key, df, [key], table=name)
        gate.check(
            check_no_silent_loss,
            gate.day("bronze", source),
            df,
            gate.day("silver_quarantine", source),
            key,
            table=name,
        )
    for name in ("silver_invoices", "silver_expenses"):
        gate.check(check_zero_null_eur, gate.day("silver", name), "amount_eur", table=name)

    # Zero rows are correct outside the pulse waves, so there is no non-empty check here.
    responses = gate.day("silver", "silver_survey_responses")
    answers = gate.day("silver", "silver_survey_answers")
    gate.check(check_unique_key, responses, ["survey_id"], table="silver_survey_responses")
    gate.check(
        check_no_silent_loss,
        gate.day("bronze", "employee_surveys"),
        responses,
        gate.day("silver_quarantine", "survey_responses"),
        "survey_id",
        table="silver_survey_responses",
    )
    gate.check(
        check_unique_key, answers, ["survey_id", "question_id"], table="silver_survey_answers"
    )

    return gate.finish()


if __name__ == "__main__":
    run_from_command_line(run, "dq-silver-gate")
