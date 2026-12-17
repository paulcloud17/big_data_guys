# Orchestration and Data Quality

Owner: Jan Lánský (`JLan23`). Code: `dags/medallion_daily_dag.py`, `dq/`, the three
`dq_*_gate.py` jobs, `spark_jobs/run_pipeline.py`, `spark_jobs/refresh_reporting.py`.

## 1. DAG

```mermaid
flowchart LR
    S[sense_landing_files] --> B[bronze_ingest<br/>5 jobs] --> GB{dq_bronze_gate}
    GB --> W[silver_transform] --> GS{dq_silver_gate}
    GS --> G[gold_marts<br/>5 jobs] --> GG{dq_gold_gate} --> R[refresh_reporting_layer]
```

Dependencies inside `silver_transform`:

| Task | Waits for | Why |
| :--- | :--- | :--- |
| `transform_timesheets` | `transform_employees_scd2` | needs `termination_date` |
| `transform_invoices_expenses` | `transform_projects`, `transform_fx_rates` | orphan check, EUR conversion |
| `transform_crm_events` | `transform_clients` | client tier |
| `transform_surveys` | – | needs only Bronze |

| Setting | Value | Reason |
| :--- | :--- | :--- |
| `max_active_runs` | 1 | SCD2 history must be built day by day |
| `max_active_tasks` | 2 | the Spark worker has two cores |
| `spark.cores.max` / `spark.executor.memory` | 1 / 768m | two applications fit on the 2 GB worker |
| `retries`, `execution_timeout` | 2 after 1 min, 30 min | temporary errors recover, stuck jobs end |
| `on_failure_callback` | `_on_task_failure` | logs task, date, run and error |
| `end_date` | 2026-09-27 | last holdout day, no files arrive later |

`sense_landing_files` requires `fx_rates` only on weekdays and never requires
`employee_surveys`, which arrive only in pulse waves.

A Gold job that is still the starter stub (`raise NotImplementedError`) shows as *skipped*.
It starts running by itself once the stub is replaced, the DAG does not change.

## 2. Idempotency

| Layer | How one `batch_date` is written |
| :--- | :--- |
| Bronze full load, Silver dimensions | whole table is overwritten |
| Bronze daily, Silver facts, quarantine | `replaceWhere _batch_date = <day>` |
| `silver_employees_scd2` | the day is rewound and applied again |
| `silver_fx_rates_daily` | rebuilt from all Bronze rates; the end date never moves back |
| `dq_audit_results` | rows of the same `(batch_date, layer, table_name)` are replaced |
| `dq_daily_row_counts` | `replaceWhere batch_date = <day>` |

Parallel Silver tasks write to the same audit table. Delta rejects the slower writer when two
commits conflict, so `write_audit_results` repeats the operation up to five times.

`tests/test_dq_gates_and_pipeline.py` runs Friday to Sunday, repeats the **oldest** day and
compares the row count of every table.

## 3. DQ gates

A gate first writes its results to `dq/dq_audit_results` and only then stops the DAG, so a
failure is always visible in the dashboard. ERROR stops the DAG, WARN is only logged.

| Gate | Check | Severity |
| :--- | :--- | :---: |
| Bronze | 3 full-load and 5 daily tables are not empty; `fx_rates` may be empty on weekends | ERROR |
| Bronze | `_batch_date`, `_ingested_at`, `_source_file` are never NULL | ERROR |
| Silver | every table has rows for the day (surveys excepted) | ERROR |
| Silver | primary keys are unique and not NULL | ERROR |
| Silver | `scd2_no_overlaps` on half-open `[valid_from, valid_to)` | ERROR |
| Silver | FX rates exist for the day, also on weekends, and are not NULL | ERROR |
| Silver | `amount_eur` is never NULL in invoices and expenses | ERROR |
| Silver | `no_silent_loss`: every Bronze key is in Silver or in quarantine | ERROR |
| Gold | required columns, unique grain, KPI ranges (e.g. eNPS from −100 to 100) | ERROR |
| Gold | mart not built yet; eNPS or churn mart empty | WARN |

Soft checks such as the quarantine ratio (> 8 %), orphan rate, duplicate rate and zombie
timesheets are emitted by the Silver jobs themselves. Gate results use the layer name
`silver_gate`, so they do not overwrite the results of those jobs.

`refresh_reporting_layer` writes `dq/dq_daily_row_counts` (`batch_date`, `table_name`,
`ingested_rows`, `silver_rows`, `quarantined_rows`, `duplicates_removed`) for the
*Pipeline & DQ Health* view.

## 4. Commands

```bash
# Airflow: one day / the 14-day slice
docker compose exec airflow-scheduler airflow dags unpause medallion_daily_pipeline
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-01 -e 2026-01-01
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-01 -e 2026-01-14

# Run finished days again (idempotency)
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-05 -e 2026-01-05 --reset-dagruns -y

# The same jobs in one Spark session, much faster for long ranges (200 days, holdout)
docker compose run --rm --no-deps -e "SPARK_MASTER_URL=local[2]" spark-master spark-submit --master "local[2]" --driver-memory 3g /opt/workspace/spark_jobs/run_pipeline.py --start-date 2026-01-01 --end-date 2026-01-14
```

Days must be processed in order, because SCD2 refuses to insert a change before a newer one.
Do not run Airflow and `run_pipeline.py` at the same time.

## 5. Measured runs

| Run | Result | Duration |
| :--- | :--- | :--- |
| 14 days, Airflow | *fill in* | *fill in* |
| `2026-01-05` repeated | *fill in* | *fill in* |
| 200 days, `run_pipeline.py` | *fill in* | *fill in* |
