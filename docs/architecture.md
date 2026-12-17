# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

```mermaid
flowchart LR
    Landing["Landing Zone<br/>10 datasets"] --> Bronze["Bronze (Delta, raw)<br/>+ _batch_date, _ingested_at, _source_file"]
    Bronze --> DQBronze{"DQ Bronze gate"}
    DQBronze --> Silver["Silver (Delta, conformed)<br/>SCD2, FX LOCF, EUR amounts, skew-safe CRM"]
    Silver --> Quarantine["silver_quarantine<br/>dq_reasons per rejected row"]
    Silver --> DQSilver{"DQ Silver gate"}
    DQSilver --> Gold["Gold (5 marts + project summary + comments)"]
    Gold --> DQGold{"DQ Gold gate"}
    DQBronze -.-> Audit[("dq_audit_results")]
    DQSilver -.-> Audit
    DQGold -.-> Audit
    DQGold --> Refresh["refresh_reporting<br/>dq_daily_row_counts"]
    Refresh --> Reporting["Streamlit + DuckDB<br/>4 views, Gold and DQ tables only"]
    Gold --> Reporting
    Airflow["Airflow DAG<br/>one batch_date per run"] -.-> Landing
```

---

## 2. Storage Format & Partitioning Strategy

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | `replaceWhere` on one day |
| **Silver** | `lakehouse/silver/<table>` | `_batch_date` for daily facts, none for dimensions, SCD2 and FX | `replaceWhere` on one day / full overwrite |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Delete `_batch_date` + append |
| **Gold** | `lakehouse/gold/<table>` | none (`gold_client_engagement`: `_batch_date`) | Each mart is rebuilt from all Silver data and overwritten in one Delta commit; the CRM mart uses `replaceWhere` on the day |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

<!-- TODO: Document your SCD Type 2 design in detail:
1. Interval convention: Closed `[valid_from, valid_to]` vs. Half-open `[valid_from, valid_to)` and what sentinel value (e.g. `9999-12-31` or `NULL`) is used for `is_current = true`.
2. Tracked attributes (`department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, `churn_type`).
3. How consecutive snapshots without attribute changes are collapsed or skipped.
4. Exact point-in-time join predicate used in `gold_project_profitability` when joining `silver_timesheets` on `work_date`.
-->

- **Interval Convention:** Half-open `[valid_from, valid_to)` — `valid_from` is included (`work_date >= valid_from`) and `valid_to` is excluded (`work_date < valid_to`).
- **Open-End Sentinel:** `NULL` — current (`is_current = true`) rows use `valid_to = NULL` to represent an open-ended validity interval.
- **Point-in-Time Join Condition:**
  ```sql
  ts.emp_id = emp.emp_id AND ts.work_date >= emp.valid_from AND (emp.valid_to IS NULL OR ts.work_date < emp.valid_to)
  ```

#### Example (`EMP_0496` rate change, as of January 3, 2026)

As of January 3, 2026, `EMP_0496`'s `hourly_rate_eur` changed from `48.79` (observed in the `2026-01-01` and `2026-01-02` snapshots) to `54.17` starting on `2026-01-03`:

| `emp_id` | `hourly_rate_eur` | `valid_from` (inclusive) | `valid_to` (exclusive) | `is_current` |
| :--- | ---: | :---: | :---: | :---: |
| `EMP_0496` | `48.79` | `2026-01-01` | `2026-01-03` | `false` |
| `EMP_0496` | `54.17` | `2026-01-03` | `NULL` | `true` |

Under `[valid_from, valid_to)`, a timesheet on `2026-01-02` matches the first record (`48.79`), while a timesheet on `2026-01-03` matches the current record (`54.17`, with `valid_to = NULL`) with no overlap.

---

## 4. Near-Duplicate Tie-Breaker Policy

<!-- TODO: Document your deterministic tie-breaker rule (`Window.partitionBy(id).orderBy(...)`) for resolving exact and near-duplicates in `timesheets` (`ts_id`), `expenses` (`exp_id`), and `employee_surveys` (`survey_id`). Explain why it is deterministic across re-runs. -->

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | `Window.partitionBy("ts_id").orderBy(valid_hours_rank ASC, has_project_rank ASC, hours ASC NULLS LAST, emp_id ASC NULLS LAST, project_id ASC NULLS LAST, work_date ASC NULLS LAST, _ingested_at DESC NULLS LAST, _source_file ASC NULLS LAST)` where `valid_hours_rank = 0` for `0 < hours <= 24` else `1`, and `has_project_rank = 0` for `project_id IS NOT NULL` else `1`. | Prefers a valid `(0, 24]` entry with a project over a corrupted near-duplicate, then picks the lowest valid positive `hours` for conservative labor-cost attribution; remaining columns provide a total deterministic order across Spark partitions and re-runs. |
| `expenses` | `exp_id` | `orderBy(_source_row_id ASC, _ingested_at ASC)`, keep `row_number() = 1` | First occurrence in the daily file is the original record, later rows are re-sends. `_source_row_id` = `monotonically_increasing_id()` from Bronze (one small file = one partition, so it follows file order) → same winner on every re-run. Removed rows counted in `duplicate_rate`. Same rule for `invoices` (`inv_id`). Details: [`finance.md`](./finance.md#expenses-dedup-tie-breaker) |
| `employee_surveys` | `survey_id` | Latest valid UTC submission time, then smallest SHA-256 of business fields, batch date and source path | Ranking precedes explosion and is independent of Spark input order and ingestion time. |

---

### CRM and survey Silver tables

Daily runs replace the requested `_batch_date` with Delta `replaceWhere`. A backfill uses
the inclusive date range in the same predicate. Empty replacements clear stale quarantine
rows. Unrelated dates stay intact. The optional upper bound is intended for contiguous
Bronze loads. Only CRM requires a batch every day.

| Table | Grain | Fields used downstream |
| :--- | :--- | :--- |
| `silver_crm_events` | One event per `event_id` | UTC `event_ts`, `event_date`, `client_id`, `client_tier`, `event_type`, `latency_ms`, `severity`, `arr_delta_eur` |
| `silver_survey_responses` | One deduplicated `survey_id` | `emp_id`, UTC `submitted_at`, `survey_wave`, `enps_score`, `enps_category`, `is_valid_enps`, `overall_comment` |
| `silver_survey_answers` | One valid `(survey_id, question_id)` | `emp_id`, `survey_wave`, `dimension`, `numeric_score`, `written_answer`, `has_written_comment`, catalog limits and prompt |

The CRM job retains `payload_raw` and extracts four typed attributes for each of the five
event types. Attributes of other types remain null. A left join keeps unmatched events
available for quarantine. All rejected rows include `_batch_date` and `dq_reasons`.

Survey waves 1 and 2 cover 9–16 January and 20–27 February 2026 respectively. A future
unscheduled submission remains available with a null wave. For each winning submission,
`explode` produces one row per answer. Question metadata supplies the label and bounds.
Blank comments are normalized to null and flagged without rejecting a valid score.
Missing identifiers, unparseable submission times and absent answer arrays go to
`silver_quarantine/survey_responses`. Invalid scores, unknown or duplicate question
IDs and inconsistent Q01 scores go to `silver_quarantine/survey_answers`.

For Q01, the submitted score and the unique answer must agree and be in 0–10.
The raw score remains in `enps_score_raw`. An invalid Q01 leaves the cleaned score and
category null while the other valid answers survive. Gold should count only
`is_valid_enps = true` for the eNPS denominator. Detractors score 0–6, Passives 7–8
and Promoters 9–10. Driver averages use the valid answers to Q02–Q10.

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

For 1–14 January, `VIP_CORP_001` produces 19,151 of 42,507 events (45.05%). Across
200 development days the corresponding counts are 270,855 of 601,497. Hash partitioning
on `client_id` routes all VIP events to the same partition during a sort-merge join.
Broadcasting the 300-row client dimension allows each task to join its own events
locally. A later aggregation by client may still require a shuffle.

[`compare_crm_joins.py`](../spark_jobs/compare_crm_joins.py) materializes both inputs
before measurement. Both left joins use the same eight event partitions. Adaptive
execution and automatic broadcasting are disabled in a separate SQL session to keep
the physical plans distinct. The benchmark checks the physical operators, total
cardinality and a checksum of event and client IDs per tier before comparing the stages.

### Spark UI evidence

The [verification command](runbook.md#crm-and-enps) exports the application, job and
stage IDs along with the task metrics from the same event log used by Spark History
Server. For each query the measured stage performs the join and the partial aggregation.
The final reduction of tier totals is excluded. Task durations are measured from launch
to finish, shuffle read is local plus remote bytes, and spill totals cover all successful
tasks in the selected attempt.

<!-- crm-metrics-start -->
Measured with `scripts/verify_crm_enps.py --days 14` (local[2], 8 shuffle partitions,
AQE and auto-broadcast disabled for the comparison). The input is 42,507 events, of which
19,151 (45.05%) belong to `VIP_CORP_001`, joined with 300 clients. Both runs return the same
per-tier checksums.

| Metric (join stage) | SortMergeJoin | BroadcastHashJoin |
| :--- | ---: | ---: |
| Tasks | 8 | 8 |
| Stage duration | 790 ms | 271 ms |
| Max task duration | 370 ms | 76 ms |
| Median task duration | 125.5 ms | 60.5 ms |
| Max / median task ratio | 2.9x | 1.3x |
| Peak shuffle read per task | 238,343 B | 0 B |
| Memory / disk spill | 0 / 0 B | 0 / 0 B |

With the sort-merge join, all 19,151 `VIP_CORP_001` rows hash to the same shuffle
partition. The slowest task runs at 2.9 times the median. The broadcast join ships the 300-row client table
to every executor. This removes the shuffle on the event side, so the hot key never
concentrates in one partition. The stage becomes 2.9 times faster, and task times
even out. The absolute times are small because the 14-day sample is small. The task
imbalance and the removed shuffle are the evidence of the effect.
<!-- crm-metrics-end -->

**Spark UI evidence** (History Server, application `local-1796947607343`):

- [SortMergeJoin, stage 57](evidence/crm_join_sortmerge.png). Both inputs pass through
  an `Exchange`, and the stage reads 500.7 KiB / 42,807 records of shuffle. Per task, the
  median shuffle read is 36.9 KiB / 2,873 records. The max is 232.8 KiB / 21,929 records:
  one task receives the partition that holds the 19,151 `VIP_CORP_001` events, about
  6 times the median.
- [BroadcastHashJoin, stage 61](evidence/crm_join_broadcast.png) and
  [its task metrics](evidence/crm_join_broadcast_metrics.png). There is no shuffle read
  for the join: the events are joined in place against the broadcast client table. The
  `Exchange RoundRobinPartitioning(8)` in the DAG is the benchmark's even input
  repartition, not a join shuffle. Every task reads the same 133.8 KiB, and task
  durations range from 33 to 64 ms.

The UI shows executor run time per task. The table above uses launch-to-finish time from
the event log, so its values are slightly higher.

**Known limitations (CRM and eNPS).**

- **Non-atomic publishing across tables.** Each Silver job replaces its clean,
  quarantine and answer tables in separate Delta commits. Delta has no multi-table
  transaction. If a job fails midway, the tables can disagree for that date until it
  is rerun. A rerun of the same date always repairs them, because every write replaces
  the `_batch_date` scope.
- **Audit table writes.** `dq/framework.py` (shared) deletes the audit scope and then
  appends new rows. Two jobs writing the same scope at the same moment could race. The
  DAG runs one job per scope (`max_active_runs=1`), so this does not happen in normal
  operation.
- **Shared verification root.** `scripts/verify_crm_enps.py` always writes
  `lakehouse/crm_enps_verification/`, so run one instance at a time.
- **No authentication in the reporting app.** The Streamlit app, including the CRM tab,
  is meant for the local Docker network only. Exposing it beyond that needs an
  authenticating proxy.

---

## 6. Data Quality & Quarantine Architecture

<!-- TODO: List all Hard (`severity = ERROR`) and Soft (`severity = WARN`) checks implemented across Bronze, Silver, and Gold, along with quarantine routing rules and threshold justifications. -->

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Silver | `silver_clients` | `not_null_client_id` | `ERROR` | `client_id IS NOT NULL` (Reference sample) | Fail task |
| Silver | `silver_fx_rates_daily` | `not_null_rate` + completeness | `ERROR` | no NULL rate; 6 pairs × every day of the spine | Fail task, previous table kept |
| Silver | `silver_invoices`, `silver_expenses` | `not_null_*`, `unique_*` | `ERROR` | business key non-null and unique per batch | Fail task, nothing published |
| Silver | `silver_invoices`, `silver_expenses` | `zero_null_amount_eur` | `ERROR` | every row converted to EUR | Fail task, nothing published |
| Silver | `silver_invoices`, `silver_expenses` | `quarantine_ratio` | `WARN` | > 8 % of the batch quarantined | Log, continue |
| Silver | `silver_invoices` | `orphan_invoice_rate` | `WARN` | > 2 % `project_id` not in `silver_projects` (rows quarantined) | Log, continue |
| Silver | `silver_invoices`, `silver_expenses` | `duplicate_rate` | `WARN` | > 10 % duplicate business keys removed | Log, continue |
| Silver | `silver_projects` | `not_null_project_id` | `ERROR` | + zero valid projects is a hard failure | Fail task, previous table kept |
| Silver | `silver_crm_events` | `non_empty`, `unique_event_id` | `ERROR` | At least one clean event per day, no duplicate clean IDs | Stop before replacing Silver |
| Silver | `silver_crm_events` | `quarantined_events` | `WARN` | Missing ID, unknown client or type, bad time/date or malformed payload | Quarantine offending events |
| Silver | `silver_survey_responses` | `duplicate_survey_id`, `unexpected_answer_count`, `invalid_enps`, `quarantined_responses` | `WARN` | Extra copies, size other than ten, invalid Q01 or invalid submission | Log counts and isolate invalid records |
| Silver | `silver_survey_answers` | `quarantined_answers`, `missing_written_answer` | `WARN` | Invalid answer or absent text | Quarantine invalid answers and count missing comments before the split |
| Bronze gate | all 10 tables | `non_empty_partition`, `not_null_*` (metadata) | `ERROR` | Delivery is complete; empty `fx_rates` only on weekends, empty surveys outside waves | Stop before Silver |
| Silver gate | `silver_employees_scd2` | `unique_emp_id_valid_from`, `scd2_no_overlaps` | `ERROR` | Half-open versions never overlap | Stop before Gold |
| Silver gate | 4 daily facts, survey responses | `no_silent_loss` | `ERROR` | Every Bronze key is in Silver or in quarantine | Stop before Gold |
| Gold gate | 5 marts | `expected_columns`, `unique_*`, `range_*` | `ERROR` | Required columns, unique grain, plausible KPI values | Stop before reporting |

Finance details (quarantine reasons, publish order, validation results): [`finance.md`](./finance.md).
Gate design and all gate checks: [`orchestration_dq.md`](./orchestration_dq.md).

---

### Gold marts

| Table | Grain | Key rules |
| :--- | :--- | :--- |
| `gold_project_profitability` | project, month | net revenue = invoices + credit notes; labor cost uses the hourly rate valid on `work_date` (half-open SCD2 join) |
| `gold_project_summary` | project | the same metrics summed over all months |
| `gold_department_finance` | department, category, month | headcount at month end; billable utilization = billable hours / (headcount x weekdays x 8 h) |
| `gold_client_engagement` | client, tier, event type, date | built per day by the CRM job |
| `gold_hr_enps_analytics` | department, seniority, work mode, survey wave | eNPS = (promoters - detractors) / respondents x 100; attrition split by `churn_type` |
| `gold_hr_survey_comments` | survey, question | written answers without employee id, for the dashboard |
| `gold_employee_churn_features` | employee | snapshot 2026-01-17, features only from data up to the cut, 90-day target (NULL while unobserved) |

Every mart except the CRM one is rebuilt from all Silver data, so repeating a day or running days
out of order gives the same table. Details and KPI decisions: [`gold_reporting.md`](./gold_reporting.md).

## 7. Orchestration & Reporting Layer Design

The DAG `medallion_daily_pipeline` runs daily and processes one `batch_date` at a time:
landing check, five Bronze jobs, Bronze gate, eight Silver jobs, Silver gate, five Gold marts,
Gold gate and the reporting refresh. Tasks retry twice and time out after 30 minutes.
Dependencies, settings, idempotency and commands: [`orchestration_dq.md`](./orchestration_dq.md).
Streamlit reads only Gold and DQ Delta tables through DuckDB `delta_scan` (`reporting/db.py`).
Views: finance (`reporting/views.py`), HR and eNPS (`views.py`), CRM (`reporting/crm.py`), pipeline and DQ
health (`views.py`, from `dq_audit_results` and `dq_daily_row_counts`).
