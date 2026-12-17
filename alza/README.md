# Alza – Demand Forecasting Lab (team big_data_guys)

PySpark + GBTRegressor monthly demand forecast (course lab, separate from the Lakehouse project in the repo root).
Colab original: https://colab.research.google.com/drive/1umBRndD3apVXdUg-Dnfz7D03FAa-xQCe

This folder is its **own uv project** (PySpark 4.3 + local Java 21), independent of the root project
(PySpark 3.5.5 in Docker). Run every command from inside `alza/`.

## Setup
1. Java 21 (`openjdk-21-jdk-headless` on Ubuntu; any JDK 17/21 works).
2. `cd alza && uv sync`
3. Data (parquet, git-ignored) into `alza/data/`:
   ```
   cd data && uv run --project .. python -c "import gdown; \
   gdown.download_folder('https://drive.google.com/drive/folders/1Yv66Ng1IHcGlafsT96wWPpdRRs-sRo6F'); \
   gdown.download_folder('https://drive.google.com/drive/folders/1TnTEFGYWpmj6qqYJId8LHT_ow6bfavdC')"
   ```

## Work
- Notebook: `notebooks/Demand Forecasting Lab.ipynb`. Runs locally and in Colab (`IN_COLAB` switch).
  Local: `uv run jupyter lab` (Spark `local[4]`, 4 GB driver). Submit: Colab → File → Upload notebook → Run all.
- `explore/`: pandas scripts behind the Milestone 1 findings (`uv run python explore/03_hypotheses.py`).
- Root CI (ruff check + ruff format) also checks this folder: run `uv run ruff check . && uv run ruff format --check .` from the repo root before pushing.

## Milestone 1 key decisions
- Forecast is made at the end of month M−2 (delivery takes up to a month) → features use data up to M−2.
- Seasonality is market-wide; a product's own December jump does not repeat year to year.
- Test month Dec 2015 (mirrors validation), robustness checks Dec 2013/2014.
- Two target versions: A full product×month grid incl. zeros, B months with sales only.
- Baseline to beat on validation (Dec 2016): `baseline_pred` → RMSE 22.9k / MAE 7.3k.
