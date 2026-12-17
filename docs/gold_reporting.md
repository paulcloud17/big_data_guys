# Gold marts and reporting (owner: Gold & reporting)

## Running

The marts run in the DAG (`gold_marts`) and in `spark_jobs/run_pipeline.py`. A single job:

    docker compose run --rm spark-master spark-submit \
      /opt/workspace/spark_jobs/gold/build_project_profitability.py --batch-date 2026-01-14

Each job rebuilds its table from all Silver data that exists and overwrites it in one Delta
commit. Running a day twice, or days in any order, gives the same table. `dq_gold_gate`
checks columns, grain and KPI ranges afterwards.

## Tables

| Table | Grain | Notes |
| :--- | :--- | :--- |
| `gold_project_profitability` | project, month | net revenue = invoices + credit notes; labor cost uses the rate valid on `work_date` |
| `gold_project_summary` | project | the same metrics summed over all months |
| `gold_department_finance` | department, category, month | headcount and utilization are per department-month, repeated on each category row |
| `gold_client_engagement` | client, tier, event type, date | built by the CRM owner (`spark_jobs/common/crm.py`) |
| `gold_hr_enps_analytics` | department, seniority, work mode, survey wave | eNPS, Q02-Q10 averages, attrition, plus the counts they come from |
| `gold_hr_survey_comments` | survey, question | written answers without employee id, for the dashboard |
| `gold_employee_churn_features` | employee | snapshot 2026-01-17; built only for batch dates on or after the cut |

The eNPS and churn jobs print a message and skip when `silver_survey_*` does not exist yet
(before the first wave); the churn job also skips before the cut date.

## KPI decisions

- **Point-in-time join:** `work_date >= valid_from AND (valid_to IS NULL OR work_date < valid_to)`.
- **`gross_margin_pct`, `budget_utilization_pct`:** NULL when the denominator is 0.
- **`unpriced_hours`:** hours without a matching employee version; visible, never priced at 0.
- **Billable utilization:** billable hours / (month-end headcount x weekdays so far x 8 h).
- **Headcount:** active employees at the end of the month (or at the latest data date).
- **Survey wave:** `survey_wave` from `silver_survey_responses`; only responses with a valid eNPS count.
- **eNPS:** (promoters - detractors) / respondents x 100. The dashboard recomputes it from counts,
  never by averaging group scores.
- **Attrition rate (0-1):** employees terminated between this wave start and the next, divided
  by employees active at the wave start, split by `churn_type`.
- **Churn target:** terminated within 90 days after the cut; NULL for employees who have not
  left while the data does not yet cover the whole horizon.
- **Dashboard volumes:** rows ingested vs. quarantined come from `dq/dq_daily_row_counts`.

## Dashboard

`reporting/app.py` has five tabs. Finance, HR and DQ views are in `reporting/views.py`, KPI math
in `reporting/metrics.py`, the CRM view in `reporting/crm.py`. All of them read Gold and DQ
tables only.

## Tests

`tests/test_gold_marts.py` (PySpark, small hand-made Silver inputs) and
`tests/test_reporting.py` (KPI math and a render smoke test of the app).
