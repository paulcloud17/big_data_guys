# Operations Runbook

> **Instructions:** Keep this runbook up to date with your verified commands, backfill procedures, and troubleshooting notes.

---

## 1. Prerequisites & Environment Setup

- **Required:** Docker Desktop (with Docker Compose v2)
- **Optional (local linting / IDE support):** [`uv`](https://docs.astral.sh/uv/) (Python 3.11–3.12)

1. Create your local environment file from the template:
   ```bash
   cp .env.example .env
   ```
   *(On Linux/macOS, update `AIRFLOW_UID` in `.env` with `id -u` so container logs/outputs match your host user.)*

2. Build and start the local stack:
   ```bash
   docker compose up -d --build
   ```
   To include the optional local **MinIO** S3-compatible object store:
   ```bash
   docker compose --profile minio up -d --build
   ```

3. Verify all services are healthy:
   ```bash
   docker compose ps
   ```

---

## 2. Downloading & Verifying the Landing Dataset

Configure the Cloudflare R2 credentials provided by your instructor in `.env` (`R2_ACCOUNT_ID`, `R2_BUCKET_NAME`, `R2_PREFIX=course-2026`, `R2_STUDENT_ACCESS_KEY_ID`, `R2_STUDENT_SECRET_ACCESS_KEY`). The downloader reads `MANIFEST.sha256` under `R2_PREFIX`, downloads and verifies the ZIP archive, and extracts the 200-day dataset (`2026-01-01` – `2026-07-19`) into `./data/landing`.

### macOS / Linux / Git Bash
```bash
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
./scripts/download_data.sh

# Force re-download if ./data/landing already exists
./scripts/download_data.sh --force

# Verify existing ./data/landing without re-downloading
./scripts/download_data.sh --verify-only
```

### Windows (PowerShell)
```powershell
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
.\scripts\download_data.ps1

# Force re-download if .\data\landing already exists
.\scripts\download_data.ps1 -Force

# Verify existing .\data\landing without re-downloading
.\scripts\download_data.ps1 -VerifyOnly
```

### Inside the Spark Container (no local Python/uv required)
```bash
docker compose run --rm spark-master python3 /opt/workspace/scripts/download_data.py
```

---

## 3. Running Individual PySpark Jobs

Execute PySpark jobs inside the `spark-master` container against the local Spark cluster (or `local[*]`):

```bash
# Reference Bronze job (clients)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

# Reference Silver job (clients + quarantine + sample DQ audit)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01
```

### CRM and eNPS

Run from the root of the repository with Docker Desktop running. The tests use temporary
Delta tables. The verification command creates isolated inputs from the local course
files using the Bronze schema of `spark_jobs/bronze/ingest_crm_surveys.py`
([PR #10](https://github.com/paulcloud17/big_data_guys/pull/10)). Each invocation replaces the
verification tables under `lakehouse/crm_enps_verification/` and leaves the regular
lakehouse tables untouched.

```powershell
docker compose run --rm --no-deps -T spark-master pytest -q tests/test_silver_crm.py tests/test_silver_surveys.py
docker compose run --rm --no-deps -T -e "SPARK_MASTER_URL=local[2]" spark-master /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/workspace/scripts/verify_crm_enps.py
```

Append `--days 14` to the second command for a short run. The default runs 200 days
and also checks the first 14 days. The following counts are expectations from the
course files. The execution report includes a `verified_counts` entry for each
window that passed.

| Check | 1–14 January | 1 January – 19 July |
| :--- | ---: | ---: |
| CRM events | 42,507 | 601,497 |
| VIP events | 19,151 | 270,855 |
| Raw surveys | 787 | 2,059 |
| Unique submissions | 746 | 1,954 |
| Invalid Q01 | 4 | 11 |
| Valid answers | 7,422 | 19,431 |
| Quarantined answers | 38 | 109 |
| Blank comments before routing | 62 | 178 |

Open `lakehouse/crm_enps_verification/spark_metrics.json` after completion. For the
UI, run `docker compose up -d spark-history` and open
[History Server](http://localhost:18080). Select the reported application and the
two stage IDs. Keep the aggregate results in [architecture.md](architecture.md).
Do not commit data files or event logs.

#### Daily production jobs

First load `bronze/crm_events` and `bronze/employee_surveys` with
`spark_jobs/bronze/ingest_crm_surveys.py`, `bronze/survey_questions` from [PR #8](https://github.com/paulcloud17/big_data_guys/pull/8),
and `silver/silver_clients` from the reference pipeline. With the cluster running,
use the existing `--batch-date` and optional `--run-id` arguments.

```bash
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/silver/transform_crm_events.py --batch-date 2026-01-09
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/silver/transform_surveys.py --batch-date 2026-01-09
```

For a contiguous backfill, pass `--batch-date 2026-01-01 --end-date 2026-01-14` to both
jobs after loading the full interval into Bronze. Repeat a single date to replace its
output and audit scopes. Missing survey rows outside pulse windows are expected.
A missing Bronze table means the upstream ingestion has not initialized it.

The CRM backfill runs Bronze, Silver and Gold day by day. With `--repeat` it runs each
day twice and fails if any count changes (`bronze = silver + quarantine` and
`silver = sum(gold.event_count)`). It needs `silver/silver_clients` first.

```powershell
docker compose run --rm --no-deps -T -e "SPARK_MASTER_URL=local[2]" spark-master /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/workspace/spark_jobs/crm_backfill.py --start 2026-01-01 --end 2026-01-14 --repeat
```

### Running Unit Tests
```bash
docker compose run --rm spark-master pytest -v
```

### Finance jobs (per `batch_date`, in this order)
```bash
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/bronze/ingest_finance.py --batch-date 2026-01-05
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/silver/transform_projects.py --batch-date 2026-01-05
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/silver/transform_fx_rates.py --batch-date 2026-01-05
docker compose exec spark-master spark-submit /opt/workspace/spark_jobs/silver/transform_invoices_expenses.py --batch-date 2026-01-05
```
`fx_rates` has no files on Saturdays/Sundays: the Bronze job skips them and Silver forward-fills
them (LOCF). A missing FX file on a **weekday** is an error. Design, schemas, DQ checks and the
validated sanity counts: [`finance.md`](./finance.md).

---

### Gold marts and dashboard

Gold jobs read Silver and need all Silver jobs of the same day to have run. Each job rebuilds
its table from all Silver data, so repeating a day gives the same result:

```powershell
docker compose run --rm --no-deps -T spark-master spark-submit /opt/workspace/spark_jobs/gold/build_project_profitability.py --batch-date 2026-01-14
docker compose run --rm --no-deps -T spark-master pytest -q tests/test_gold_marts.py tests/test_reporting.py
```

Jobs: `build_project_profitability.py` (also writes `gold_project_summary`),
`build_department_finance.py`, `build_client_engagement.py`, `build_hr_enps_analytics.py`
(also `gold_hr_survey_comments`), `build_employee_churn_features.py`. The eNPS and churn marts
are skipped (and the Gold gate only warns) before the first survey wave, and the churn mart
before the cut date 2026-01-17. Open the dashboard at `http://localhost:8501` and check the
overview tab for tables that are still *Not built yet*. KPI definitions: [`gold_reporting.md`](./gold_reporting.md).

---

## 4. Daily Runs & Historical Backfills (Airflow)

1. Open the Airflow UI at `http://localhost:8080` (default credentials: `admin` / `admin`).
2. Unpause the `medallion_daily_pipeline` DAG.
3. Trigger a single logical date or run a backfill via CLI:

```bash
docker compose exec airflow-scheduler airflow dags unpause medallion_daily_pipeline

# One day
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-01 -e 2026-01-01

# 14-day slice
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-01 -e 2026-01-14
```

For the full 200 days and the holdout use the one-session runner, which calls the same jobs.
Commands and measured times: [`orchestration_dq.md`](./orchestration_dq.md#4-commands).

---

## 5. Idempotency Verification Procedure

The automated proof is `tests/test_dq_gates_and_pipeline.py`: it processes three days, repeats
the oldest one and compares the row count of every Bronze, Silver, quarantine, Gold and DQ table.

```bash
docker compose run --rm --no-deps spark-master pytest -v tests/test_dq_gates_and_pipeline.py
```

On the real data, note the counts in the Streamlit overview, repeat one finished day and compare:

```bash
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline -s 2026-01-05 -e 2026-01-05 --reset-dagruns -y
```

---

## 6. Service Web UIs

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | Default login: `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Cluster workers & active applications |
| **Spark Worker UI** | `http://localhost:8082` | Worker executors & logs |
| **Spark History Server** | `http://localhost:18080` | Completed job stages & skew inspection |
| **Streamlit Reporting App** | `http://localhost:8501` | Reads Gold & DQ tables via DuckDB |
| **MinIO Console** *(optional profile)* | `http://localhost:9001` | Default login: `minioadmin` / `minioadmin` |

---

## 7. Troubleshooting & Resetting State

- **Clean Lakehouse Outputs (keep downloaded `./data/landing`):**
  ```bash
  rm -rf ./lakehouse/*
  ```
- **Full Stack Reset (wipes Airflow Postgres metadata database):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
- **Linux: `Permission denied` / "Missing mandatory landing file" although the file exists.**
  Spark runs as user `spark` (uid 185) in the containers; the downloader can create
  `./data/landing` with mode `700`, and `./lakehouse` must be writable for uid 185. Fix once:
  ```bash
  chmod -R a+rX data/landing        # read access for the containers
  chmod -R a+rwX lakehouse logs     # write access for Spark / Airflow
  ```
- **Dashboard shows "not built yet" for a Gold table.** The table does not exist before its first
  run. The eNPS mart needs `silver_survey_*` (first wave 2026-01-09), the churn mart needs a batch
  date on or after 2026-01-17. Run the Silver jobs and then the Gold job for that date.
- **Gold gate fails on missing columns.** `dq_gold_gate` lists the columns each mart must have;
  a renamed column in a Gold job stops the DAG before reporting.
- **Windows without virtualization:** Docker Desktop cannot start. Use GitHub Codespaces or the
  CI run of a pull request for the Spark tests.
