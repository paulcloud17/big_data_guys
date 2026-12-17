"""The four dashboard views. They read Gold and DQ audit tables only."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting import db, metrics


def _load(relative_path: str) -> pd.DataFrame | None:
    df = db.read_delta_table(relative_path)
    if df is None or df.empty:
        st.info(f"`{relative_path}` is not built yet.")
        return None
    return df


def _pick(label: str, values: pd.Series, key: str) -> list:
    options = sorted(values.dropna().unique())
    return st.multiselect(label, options, default=options, key=key)


def _chart(figure) -> None:
    st.plotly_chart(figure, use_container_width=True)


def _table(df: pd.DataFrame) -> None:
    st.dataframe(df, use_container_width=True, hide_index=True)


def _eur(value: float) -> str:
    return f"€{value:,.0f}"


def render_finance() -> None:
    st.subheader("Finance & Project Profitability")
    st.caption("Net revenue = invoices + credit notes. Gross margin = net revenue − labor cost.")
    projects = _load("gold/gold_project_profitability")
    if projects is not None:
        months = _pick("Months", projects["year_month"], "fin_months")
        selected = projects[projects["year_month"].isin(months)]
        cards = st.columns(4)
        for card, (label, column) in zip(
            cards,
            [
                ("Net revenue", "net_revenue_eur"),
                ("Credit notes", "credit_notes_eur"),
                ("Labor cost", "labor_cost_eur"),
                ("Gross margin", "gross_margin_eur"),
            ],
        ):
            card.metric(label, _eur(selected[column].sum()))
        trend = selected.groupby("year_month", as_index=False)[
            ["net_revenue_eur", "credit_notes_eur", "labor_cost_eur"]
        ].sum()
        _chart(
            px.bar(
                trend,
                x="year_month",
                y=["net_revenue_eur", "credit_notes_eur", "labor_cost_eur"],
                barmode="group",
            )
        )
        totals = metrics.project_totals(selected).dropna(subset=["gross_margin_pct"])
        top, bottom = st.columns(2)
        top.markdown("**Top 10 projects by gross margin %**")
        top.dataframe(totals.nlargest(10, "gross_margin_pct"), hide_index=True)
        bottom.markdown("**Bottom 10 projects by gross margin %**")
        bottom.dataframe(totals.nsmallest(10, "gross_margin_pct"), hide_index=True)
        st.markdown("**Highest budget burn** (labor cost in selected months ÷ budget)")
        _table(metrics.project_totals(selected).nlargest(15, "budget_utilization_pct"))

    spend = _load("gold/gold_department_finance")
    if spend is not None:
        departments = _pick("Departments", spend["department"], "fin_departments")
        selected = spend[spend["department"].isin(departments)]
        by_category = selected.groupby(["department", "category"], as_index=False)[
            "total_expense_eur"
        ].sum()
        _chart(px.bar(by_category, x="department", y="total_expense_eur", color="category"))
        st.markdown("**Headcount and billable utilization**")
        _table(
            selected[
                ["department", "year_month", "headcount", "billable_utilization_pct"]
            ].drop_duplicates()
        )


def render_hr() -> None:
    st.subheader("HR, Attrition & eNPS Pulse")
    st.caption("eNPS = (% promoters 9–10 − % detractors 0–6), range −100 to +100.")
    hr = _load("gold/gold_hr_enps_analytics")
    if hr is not None:
        wave = st.selectbox("Survey wave", sorted(hr["survey_wave"].unique()), key="hr_wave")
        departments = _pick("Departments", hr["department"], "hr_departments")
        in_wave = hr[hr["survey_wave"] == wave]
        selected = in_wave[in_wave["department"].isin(departments)]
        company = metrics.enps_by(in_wave, ["survey_wave"])
        st.metric(
            "Company eNPS",
            "n/a" if company.empty else f"{company['enps_score'].iloc[0]:.1f}",
        )
        _chart(px.bar(metrics.enps_by(selected, ["department"]), x="department", y="enps_score"))
        st.markdown("**Driver scores Q02–Q10** (1–5)")
        _chart(px.bar(metrics.driver_averages(selected), x="question", y="average_score"))
        for column, container in zip(["department", "work_mode"], st.columns(2)):
            container.markdown(f"**Attrition by {column} (%)**")
            container.plotly_chart(
                px.bar(
                    metrics.attrition_by(selected, [column]),
                    x=column,
                    y=["voluntary_pct", "involuntary_pct"],
                ),
                use_container_width=True,
            )

    features = _load("gold/gold_employee_churn_features")
    if features is not None:
        st.markdown("**Churn within 90 days by compa ratio** (snapshot 2026-01-17)")
        _table(metrics.attrition_by_compa(features))

    comments = _load("gold/gold_hr_survey_comments")
    if comments is not None:
        st.markdown("**Written comments**")
        departments = _pick("Comment departments", comments["department"], "com_departments")
        dimensions = _pick("Dimensions", comments["dimension"], "com_dimensions")
        search = st.text_input("Search text", key="com_search")
        shown = comments[
            comments["department"].isin(departments) & comments["dimension"].isin(dimensions)
        ]
        if search:
            shown = shown[shown["written_answer"].str.contains(search, case=False, regex=False)]
        _table(
            shown[
                ["survey_wave", "department", "dimension", "numeric_score", "written_answer"]
            ].head(200)
        )


def render_dq() -> None:
    st.subheader("Pipeline & Data Quality Health")
    audit = _load("dq/dq_audit_results")
    if audit is None:
        return
    layers = _pick("Layers", audit["layer"], "dq_layers")
    selected = audit[audit["layer"].isin(layers)]
    cards = st.columns(3)
    for card, status in zip(cards, ["PASS", "WARN", "FAIL"]):
        card.metric(status, int((selected["status"] == status).sum()))

    counts = _load("dq/dq_daily_row_counts")
    if counts is not None:
        st.markdown("**Rows ingested vs. quarantined per day**")
        volume = metrics.rows_vs_quarantined(counts)
        _chart(
            px.bar(
                volume,
                x="batch_date",
                y=["ingested_rows", "quarantined_rows"],
                barmode="group",
            )
        )

    st.markdown("**Warnings and failures by table and rule**")
    problems = selected[selected["status"] != "PASS"]
    _table(
        problems.groupby(["table_name", "check_name", "status"], as_index=False).agg(
            runs=("run_id", "count"), failed_rows=("failed_count", "sum")
        )
    )
    st.markdown("**Run history (pass / warn / fail)**")
    history = selected.groupby(["batch_date", "status"], as_index=False).size()
    _chart(px.bar(history, x="batch_date", y="size", color="status"))
    _table(selected.sort_values("checked_at", ascending=False).head(200))
