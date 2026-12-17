"""Streamlit reporting app for the CorpTech Enterprise Lakehouse.

Reads only Gold tables and the DQ tables via `reporting.db`. The views live in
`reporting.views` (finance, HR, DQ health) and `reporting.crm` (CRM).
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from reporting.crm import render_crm
from reporting.db import (
    get_lakehouse_root,
    get_table_row_count,
    table_exists,
)
from reporting.views import render_dq, render_finance, render_hr

EXPECTED_TABLES: list[tuple[str, str, str]] = [
    ("DQ", "dq/dq_audit_results", "Pipeline data quality audit log"),
    ("DQ", "dq/dq_daily_row_counts", "Rows ingested vs. quarantined per day"),
    ("Gold", "gold/gold_project_profitability", "Project revenue, labor cost & margin"),
    ("Gold", "gold/gold_project_summary", "Overall project margin & budget use"),
    ("Gold", "gold/gold_department_finance", "Department expenses & utilization"),
    ("Gold", "gold/gold_client_engagement", "CRM events, API latency & ARR delta"),
    ("Gold", "gold/gold_hr_enps_analytics", "eNPS, Q02-Q10 drivers & attrition"),
    ("Gold", "gold/gold_hr_survey_comments", "Anonymised written survey comments"),
    ("Gold", "gold/gold_employee_churn_features", "Point-in-time ML churn features"),
]


def render_overview_tab() -> None:
    """Render the Lakehouse status overview home page."""
    st.subheader("Lakehouse Table Availability")
    st.caption(f"Reading Delta Lake tables from `{get_lakehouse_root().resolve()}`")

    rows: list[dict[str, object]] = []
    for layer, rel_path, description in EXPECTED_TABLES:
        exists = table_exists(rel_path)
        row_count = get_table_row_count(rel_path) if exists else None
        rows.append(
            {
                "Layer": layer,
                "Table Path": rel_path,
                "Status": "Ready" if exists else "Not built yet",
                "Row Count": row_count if row_count is not None else 0,
                "Purpose": description,
            }
        )

    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    st.info(
        "Next steps: Run the reference `clients` pipeline (`ingest_clients.py` -> "
        "`transform_clients.py`) to verify `silver/silver_clients` and "
        "`dq/dq_audit_results` appear as **Ready** above, then implement the "
        "remaining Bronze, Silver, Gold, and Reporting views."
    )


def main() -> None:
    st.set_page_config(
        page_title="CorpTech Lakehouse Analytics",
        page_icon=":bar_chart:",
        layout="wide",
    )

    st.title("CorpTech Consulting — Enterprise Lakehouse")
    st.markdown(
        "Starter Reporting Layer powered by **Streamlit + DuckDB (`delta_scan`)**. "
        "Build out the 4 required views below using your Gold & DQ Delta tables."
    )

    with st.sidebar:
        st.header("Lakehouse Status")
        st.code(str(get_lakehouse_root()), language="text")
        if st.button("Refresh Status"):
            st.rerun()
        st.divider()
        for _, rel_path, _ in EXPECTED_TABLES:
            icon = "Ready" if table_exists(rel_path) else "Missing"
            st.text(f"[{icon}] {rel_path}")

    tab_home, tab_finance, tab_hr, tab_crm, tab_dq = st.tabs(
        [
            "Home / Overview",
            "1. Finance & Profitability",
            "2. HR, Attrition & eNPS",
            "3. CRM Engagement",
            "4. Pipeline & DQ Health",
        ]
    )

    with tab_home:
        render_overview_tab()

    with tab_finance:
        render_finance()

    with tab_hr:
        render_hr()

    with tab_crm:
        render_crm()

    with tab_dq:
        render_dq()


if __name__ == "__main__":
    main()
