"""Pure pandas KPI calculations for the dashboard (no Streamlit, no I/O)."""

from __future__ import annotations

import pandas as pd

COMPA_BINS = [0.0, 0.9, 1.0, 1.1, float("inf")]
COMPA_LABELS = ["< 0.90", "0.90-0.99", "1.00-1.09", ">= 1.10"]


def ratio(numerator: float, denominator: float, scale: float = 1.0) -> float | None:
    if pd.isna(denominator) or denominator == 0:
        return None
    return float(numerator) / float(denominator) * scale


def enps_by(df: pd.DataFrame, by: list[str]) -> pd.DataFrame:
    """Re-aggregate eNPS from counts (averaging group scores would weight them wrongly)."""
    totals = df.groupby(by, as_index=False)[
        ["respondent_count", "promoter_count", "detractor_count"]
    ].sum()
    totals = totals[totals["respondent_count"] > 0].copy()
    totals["enps_score"] = (
        (totals["promoter_count"] - totals["detractor_count"]) / totals["respondent_count"] * 100
    )
    return totals


def driver_averages(df: pd.DataFrame) -> pd.DataFrame:
    """Respondent-weighted average of each Q02-Q10 driver."""
    rows = []
    for n in range(2, 11):
        column = f"avg_q{n:02d}"
        valid = df[df[column].notna()]
        weight = valid["respondent_count"].sum()
        score = ratio((valid[column] * valid["respondent_count"]).sum(), weight)
        rows.append({"question": f"Q{n:02d}", "average_score": score})
    return pd.DataFrame(rows)


def attrition_by(df: pd.DataFrame, by: list[str]) -> pd.DataFrame:
    totals = df.groupby(by, as_index=False)[
        ["headcount_at_wave_start", "voluntary_leavers", "involuntary_leavers"]
    ].sum()
    totals = totals[totals["headcount_at_wave_start"] > 0].copy()
    for kind in ("voluntary", "involuntary"):
        totals[f"{kind}_pct"] = totals[f"{kind}_leavers"] / totals["headcount_at_wave_start"] * 100
    return totals


def attrition_by_compa(features: pd.DataFrame) -> pd.DataFrame:
    """Churn rate per compa_ratio bucket, over employees whose outcome is known."""
    known = features.dropna(subset=["churned_within_quarter", "compa_ratio"]).copy()
    known["compa_bucket"] = pd.cut(
        known["compa_ratio"], bins=COMPA_BINS, labels=COMPA_LABELS, right=False
    )
    out = known.groupby("compa_bucket", observed=True, as_index=False).agg(
        employees=("emp_id", "count"), churned=("churned_within_quarter", "sum")
    )
    out["churn_pct"] = out["churned"] / out["employees"] * 100
    return out


def project_totals(monthly: pd.DataFrame) -> pd.DataFrame:
    """Per-project totals over the selected months."""
    totals = monthly.groupby("project_id", as_index=False).agg(
        net_revenue_eur=("net_revenue_eur", "sum"),
        labor_cost_eur=("labor_cost_eur", "sum"),
        budget_eur=("budget_eur", "max"),
    )
    totals["gross_margin_eur"] = totals["net_revenue_eur"] - totals["labor_cost_eur"]
    revenue = totals["net_revenue_eur"].where(totals["net_revenue_eur"] != 0)
    budget = totals["budget_eur"].where(totals["budget_eur"] != 0)
    totals["gross_margin_pct"] = totals["gross_margin_eur"] / revenue * 100
    totals["budget_utilization_pct"] = totals["labor_cost_eur"] / budget * 100
    return totals


def rows_vs_quarantined(counts: pd.DataFrame) -> pd.DataFrame:
    """Daily ingested vs. quarantined rows from `dq/dq_daily_row_counts`."""
    return counts.groupby("batch_date", as_index=False)[
        ["ingested_rows", "silver_rows", "quarantined_rows", "duplicates_removed"]
    ].sum()
