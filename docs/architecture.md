# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

<!-- TODO: Expand this Mermaid diagram to reflect all 10 Bronze tables, your Silver cleansed & quarantine tables, the 5 Gold marts, DQ gates, Airflow orchestration, and the Streamlit/DuckDB reporting layer. -->

```mermaid
flowchart LR
    Landing["Landing Zone (./data/landing)"] --> Bronze["Bronze Layer (Delta - Raw)"]
    Bronze --> DQBronze{"DQ Bronze Gate"}
    DQBronze --> Silver["Silver Layer (Delta - Conformed)"]
    DQBronze --> Quarantine["Silver Quarantine (Delta)"]
    Silver --> DQSilver{"DQ Silver Gate"}
    DQSilver --> Gold["Gold Layer (5 Data Marts)"]
    DQSilver --> Audit["dq_audit_results (Delta)"]
    Gold --> DQGold{"DQ Gold Gate"}
    DQGold --> Reporting["Reporting Layer (Streamlit + DuckDB)"]
```

---

## 2. Storage Format & Partitioning Strategy

<!-- TODO: Document your Delta Lake directory structure, partitioning keys, and idempotent write strategy (e.g., overwrite vs. replaceWhere / Delta MERGE / delete+append by _batch_date). -->

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | <!-- TODO: e.g. replaceWhere or delete + append --> |
| **Silver** | `lakehouse/silver/<table>` | <!-- TODO --> | <!-- TODO --> |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Delete `_batch_date` + append |
| **Gold** | `lakehouse/gold/<table>` | <!-- TODO --> | <!-- TODO --> |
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
| `timesheets` | `ts_id` | <!-- TODO --> | <!-- TODO --> |
| `expenses` | `exp_id` | <!-- TODO --> | <!-- TODO --> |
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
| Silver | `silver_crm_events` | `non_empty`, `unique_event_id` | `ERROR` | At least one clean event per day, no duplicate clean IDs | Stop before replacing Silver |
| Silver | `silver_crm_events` | `quarantined_events` | `WARN` | Missing ID, unknown client or type, bad time/date or malformed payload | Quarantine offending events |
| Silver | `silver_survey_responses` | `duplicate_survey_id`, `unexpected_answer_count`, `invalid_enps`, `quarantined_responses` | `WARN` | Extra copies, size other than ten, invalid Q01 or invalid submission | Log counts and isolate invalid records |
| Silver | `silver_survey_answers` | `quarantined_answers`, `missing_written_answer` | `WARN` | Invalid answer or absent text | Quarantine invalid answers and count missing comments before the split |
| <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> |

---

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->
