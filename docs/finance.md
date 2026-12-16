# Finance Domain: Bronze → Silver

Owner: Finance (`paulcloud17`). This document covers the Finance part of the Medallion pipeline:
`fx_rates`, `invoices`, `expenses` (plus the `projects` reference table needed for the orphan
check). It is the contract for the Gold marts `gold_project_profitability` and
`gold_department_finance`, which read these Silver tables.

Code:

| Step | Module | Output |
| :--- | :--- | :--- |
| Bronze (daily) | `spark_jobs/bronze/ingest_finance.py` | `bronze/fx_rates`, `bronze/invoices`, `bronze/expenses` |
| Bronze (full load) | `spark_jobs/bronze/ingest_reference.py` (`ingest_projects`) | `bronze/projects` |
| Silver | `spark_jobs/silver/transform_projects.py` | `silver/silver_projects`, `silver_quarantine/projects` |
| Silver | `spark_jobs/silver/transform_fx_rates.py` | `silver/silver_fx_rates_daily`, `silver_quarantine/fx_rates` |
| Silver | `spark_jobs/silver/transform_invoices_expenses.py` | `silver/silver_invoices`, `silver/silver_expenses`, `silver_quarantine/invoices`, `silver_quarantine/expenses` |
| Shared | `spark_jobs/common/delta_io.py`, `spark_jobs/common/batch_date.py` | idempotent partition writes, `batch_date` validation |
| Tests | `tests/test_finance_fx.py`, `tests/test_finance_invoices_expenses.py` | |

## 1. Run order per `batch_date`

```mermaid
flowchart LR
    L1["landing/fx_rates (weekdays only)"] --> B1["bronze/fx_rates"]
    L2["landing/invoices"] --> B2["bronze/invoices"]
    L3["landing/expenses"] --> B3["bronze/expenses"]
    L4["landing/projects (full load)"] --> B4["bronze/projects"]
    B4 --> SP["silver_projects"]
    B1 --> FX["silver_fx_rates_daily<br/>(calendar spine + LOCF)"]
    B2 --> INV["silver_invoices"]
    SP -- "left_anti: orphans" --> INV
    FX -- "currency→EUR on issued_date" --> INV
    B3 --> EXP["silver_expenses"]
    FX -- "currency→EUR on expense_date" --> EXP
    INV --> G1["gold_project_profitability"]
    EXP --> G2["gold_department_finance"]
```

1. `ingest_finance.run(batch_date)`: Bronze for the three daily datasets.
2. `ingest_projects` + `transform_projects.run`: full load, so once per run is enough.
3. `transform_fx_rates.run(batch_date)`: must run **before** step 4 for the same day.
4. `transform_invoices_expenses.run(batch_date)`.

Single job from the CLI (inside `spark-master`):

```bash
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/bronze/ingest_finance.py --batch-date 2026-01-05
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/silver/transform_projects.py --batch-date 2026-01-05
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/silver/transform_fx_rates.py --batch-date 2026-01-05
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/silver/transform_invoices_expenses.py --batch-date 2026-01-05
```

## 2. Silver schemas (contract for Gold)

### `silver_fx_rates_daily`: one row per calendar day × currency pair, no gaps

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `rate_date` | date | every calendar day from the first FX date to the latest `batch_date` |
| `currency_from`, `currency_to` | string | all 6 ordered pairs of `EUR`, `USD`, `CZK` |
| `rate` | double | never NULL; weekend/holiday rows carry the last observed rate (LOCF) |
| `is_forward_filled` | boolean | `true` = no file for that day, rate copied forward |
| `source_rate_date` | date | the business day the rate actually comes from |
| `_silver_updated_at` | timestamp | technical |

Not partitioned (≈ 6 rows/day, ~1,600 rows after 270 days); full rebuild on each run.

### `silver_invoices`: partitioned by `_batch_date`

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `inv_id` | string | business key, unique |
| `client_id`, `project_id` | string | `project_id` always exists in `silver_projects` |
| `amount`, `currency` | double, string | original amount and currency (negative = credit note) |
| `issued_date`, `paid_date` | date | parsed from ISO **or** `DD.MM.YYYY`; `paid_date` NULL = open invoice |
| `is_paid` | boolean | `paid_date IS NOT NULL` |
| `is_credit_note` | boolean | `amount < 0` |
| `fx_rate_to_eur` | double | `currency → EUR` rate on `issued_date` (1.0 for EUR) |
| `amount_eur` | double | `round(amount × fx_rate_to_eur, 2)`, **signed** |
| `net_amount_eur` | double | = `amount_eur` (signed); `SUM(net_amount_eur)` = net revenue |
| `_batch_date`, `_source_file`, `_silver_updated_at` | | technical / lineage |

Gold formulas (from `SANITY_CHECKS.md`):
`invoiced_revenue_eur = SUM(amount_eur) WHERE NOT is_credit_note`,
`credit_notes_eur = SUM(amount_eur) WHERE is_credit_note` (negative),
`net_revenue_eur = invoiced_revenue_eur + credit_notes_eur = SUM(net_amount_eur)`.

### `silver_expenses`: partitioned by `_batch_date`

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `exp_id` | string | business key, unique (deduplicated) |
| `department` | string | one of the 6 departments |
| `category` | string | one of the 7 expense categories |
| `amount`, `currency` | double, string | original, `amount > 0` |
| `expense_date` | date | |
| `fx_rate_to_eur`, `amount_eur` | double | conversion on `expense_date` |
| `_batch_date`, `_source_file`, `_silver_updated_at` | | technical / lineage |

### `silver_projects` (full load)

`project_id`, `client_id`, `budget_eur`, `status` (`Planned`, `Active`, `Completed`, `OnHold`)
plus Bronze metadata. Used for the orphan check and `budget_utilization_pct` in Gold.

### Quarantine tables

`silver_quarantine/{invoices,expenses,fx_rates,projects}` hold the **original row** plus
`dq_reasons` (`array<string>`) and `_batch_date`. Nothing is dropped silently.

## 3. Design decisions

### FX: calendar spine + LOCF
FX files arrive **only on weekdays** (142 files for 200 days), but invoices and expenses arrive every
day. A plain join on the date would give weekend rows a NULL rate. So:

1. **Spine:** `sequence(first_fx_date, end_date)` exploded to one row per day, cross-joined with
   the **fixed** set of 6 pairs (not the pairs seen in the data, so a pair that disappears shows up
   as NULL and fails the hard check instead of silently vanishing).
2. Left-join the observed rates onto the spine. Weekend rows have `rate = NULL`.
3. **LOCF:** `last(rate, ignorenulls=True)` over
   `Window.partitionBy(pair).orderBy(rate_date).rowsBetween(unboundedPreceding, currentRow)`, so
   Saturday and Sunday inherit Friday's rate.
4. `end_date = max(batch_date, current Silver end)`, so a backfill of an old day never shortens the
   table, and the table is rebuilt from **all** Bronze rows, so a backfill never replaces later
   observed rates with stale ones.

Holdout: FX files end Friday 2026-09-25; 09-26/09-27 are filled from Friday.

### Invoices: mixed date formats
`coalesce(to_date(x, 'yyyy-MM-dd'), to_date(x, 'dd.MM.yyyy'))`: the first format that parses
wins. A string that matches neither stays NULL and is quarantined (`invalid_issued_date` /
`invalid_paid_date`). The raw strings stay untouched in Bronze.

### Invoices: credit notes
A negative `amount` is a **valid credit note**, not an error. It stays in Silver with
`is_credit_note = true`. The EUR conversion keeps the sign, so revenue sums need no special case.
`paid_at = NULL` is a valid open invoice.

### Invoices: orphan quarantine
`left_anti` join against `silver_projects` returns invoices whose `project_id` has no match
(`PRJ_ORPHAN_*`) → quarantined with `orphan_project_id`. Projects (800 rows) are **broadcast**, so
the join needs no shuffle of the invoices.
If a missing project is delivered later, re-running the affected `batch_date` promotes those
invoices into Silver (the run is idempotent).

### EUR conversion
Broadcast left join of `silver_fx_rates_daily` (`currency_to = 'EUR'`) on
`(date, currency)`; EUR rows use 1.0. A missing rate is deliberately left NULL so that the hard
check `zero_null_amount_eur` stops the pipeline instead of silently hiding a gap.

### Expenses: dedup tie-breaker
Duplicates (exact copies and near-duplicates with a different `amount`) occur within the same daily
file. Rule: `Window.partitionBy("exp_id").orderBy(_source_row_id ASC, _ingested_at ASC)`, keeping
`row_number() = 1`, i.e. **the first occurrence in the file wins** (the original record; later rows
are re-sends). `_source_row_id` is `monotonically_increasing_id()` assigned in Bronze. A daily
file is small and read as one Spark partition, so the id increases in file order and is
deterministic across re-runs. Invoices use the same rule on `inv_id`.
Removed duplicates are counted in the `duplicate_rate` audit check.

### FX duplicate tie-breaker
Same `(rate_date, pair)` more than once: latest `_batch_date`, then latest `_ingested_at`, then
first in file (`_source_row_id`), then lowest `rate`. Fully deterministic.

## 4. Incremental loads & idempotency

| Table | Strategy |
| :--- | :--- |
| `bronze/fx_rates`, `bronze/invoices`, `bronze/expenses` | partitioned by `_batch_date`; Delta `replaceWhere _batch_date = '<day>'` |
| `silver_invoices`, `silver_expenses` + their quarantine | partitioned by `_batch_date`; `replaceWhere` |
| `silver_fx_rates_daily` + quarantine | full rebuild from all Bronze, `overwrite` (tiny table) |
| `bronze/projects`, `silver_projects` + quarantine | full load, `overwrite` |

`replaceWhere` deletes that day's rows and writes the new ones **in one atomic Delta commit**:
a re-run replaces the day instead of appending it, and a crash leaves the previous version intact.

Safeguards:
- `batch_date` must be an exact ISO date (`spark_jobs/common/batch_date.py`) before it reaches a
  path or a `replaceWhere` predicate, so a crafted value can never widen the overwrite.
- A **missing** FX file is skipped only on Saturday/Sunday; on a weekday it raises.
  Missing invoice/expense files always raise.
- A landing file that exists but is **empty** raises before writing, so a truncated re-delivery
  can't wipe an ingested day.
- An empty Bronze batch in Silver raises instead of publishing an empty day.
- **DQ gate before publish:** all Silver jobs compute → write audit → enforce hard checks → only
  then write Silver/quarantine. A failed run leaves the previous good data untouched.
- Concurrency assumption: one writer per table at a time; the DAG runs dates sequentially
  (`max_active_runs=1`).

## 5. Data quality checks (`dq_audit_results`)

| Table | Check | Severity | Rule |
| :--- | :--- | :---: | :--- |
| `silver_fx_rates_daily` | `not_null_rate` | ERROR | no NULL rate on the spine |
| `silver_fx_rates_daily` | completeness | ERROR | exactly 6 pairs × number of days |
| `silver_invoices` | `not_null_inv_id`, `unique_inv_id` | ERROR | business key |
| `silver_invoices` | `zero_null_amount_eur` | ERROR | every row converted to EUR |
| `silver_invoices` | `quarantine_ratio` | WARN | > 8 % of the batch quarantined |
| `silver_invoices` | `orphan_invoice_rate` | WARN | > 2 % orphan `project_id` |
| `silver_invoices` | `duplicate_rate` | WARN | > 10 % duplicate `inv_id` rows |
| `silver_expenses` | `not_null_exp_id`, `unique_exp_id` | ERROR | business key |
| `silver_expenses` | `zero_null_amount_eur` | ERROR | every row converted to EUR |
| `silver_expenses` | `quarantine_ratio` | WARN | > 8 % quarantined |
| `silver_expenses` | `duplicate_rate` | WARN | > 10 % duplicate `exp_id` rows |
| `silver_projects` | `not_null_project_id` | ERROR | + zero valid projects is a hard failure |

Quarantine reasons: invoices `missing_inv_id`, `invalid_issued_date`, `invalid_paid_date`,
`paid_before_issued`, `invalid_currency`, `missing_amount`, `orphan_project_id`;
expenses `missing_exp_id`, `invalid_expense_date`, `invalid_department`, `invalid_category`,
`invalid_currency`, `invalid_amount`; FX `invalid_rate_date`, `invalid_currency_from`,
`invalid_currency_to`, `same_currency_pair`, `invalid_rate` (NULL, ≤ 0, NaN, ±Infinity).

## 6. Validation against the real dataset

Run day by day (`2026-01-01` … `2026-01-14`), exactly as the DAG would, then compared with
`docs/SANITY_CHECKS.md` (v0.3.1):

| Check (days 1–14) | Expected | Result |
| :--- | ---: | ---: |
| Bronze `fx_rates` rows / partitions | 60 / 10 | 60 / 10 |
| `silver_fx_rates_daily` rows, NULL rates | 84, 0 | 84, 0 (24 forward-filled) |
| Raw invoices / EU-format `issued_at` | 4,445 / 441 | 4,445 / 441 |
| Orphans quarantined | 43 | 43 |
| `silver_invoices` rows | 4,402 | 4,402 |
| Credit notes in Silver | 450 | 450 |
| Unpaid in Silver | 1,335 | 1,335 |
| NULL `issued_date` / `amount_eur` | 0 / 0 | 0 / 0 |
| Expenses raw → distinct `exp_id` | 7,191 → 6,552 | 7,191 → 6,552 |

Idempotency: re-running 2026-01-06 (weekday) and 2026-01-10 (Saturday) on top of the 14-day
lakehouse left every Bronze, Silver and quarantine row count **and** `SUM(amount_eur)` unchanged.

### 6b. Full 200-day backfill (`2026-01-01` … `2026-07-19`)

All 200 days run in order on a fresh lakehouse: **200/200 succeeded, 0 ERROR checks**.

| Check (days 1–200) | Expected | Result |
| :--- | ---: | ---: |
| Bronze `fx_rates` rows / partitions (weekdays only) | 852 / 142 | 852 / 142 |
| `silver_fx_rates_daily` rows (200 days × 6 pairs), NULL rates | 1,200, 0 | 1,200, 0 (348 = 58 weekend days × 6 forward-filled) |
| Raw invoices / EU-format `issued_at` | 62,480 | 62,480 / 6,436 |
| Orphans quarantined (`orphan_project_id`) | all `PRJ_ORPHAN_*` | 648 (= all raw orphans) |
| `silver_invoices` rows (unique `inv_id`) | 62,480 − 648 | 61,832 |
| Credit notes / unpaid in Silver | | 6,188 / 18,638 |
| NULL `issued_date` / `amount_eur` | 0 / 0 | 0 / 0 |
| Expenses raw → distinct `exp_id` = Silver | 101,491 → | 92,264 |

Soft checks raised as designed: `duplicate_rate` WARN on 47 expense batches and
`orphan_invoice_rate` WARN on 7 invoice batches (days where orphans exceeded 2 %); neither stops the pipeline.

Holdout readiness: on top of the full 200-day lakehouse, re-running the last day `2026-07-19`
(Sunday, no FX file), the Friday `2026-07-17` and an old backfill day `2026-02-10` left every
Bronze, Silver and quarantine row count **and** `SUM(amount_eur)` unchanged
(`silver_invoices` 354,424,354.96 EUR, `silver_expenses` 31,845,316.80 EUR). The FX spine kept its
end date (`2026-07-19`) after the backfill.
