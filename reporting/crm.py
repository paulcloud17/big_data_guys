"""Streamlit view of the `gold_client_engagement` mart."""

import pandas as pd
import streamlit as st

from reporting.db import read_delta_table


def render_crm():
    st.subheader("CRM client engagement")
    data = read_delta_table("gold/gold_client_engagement")
    if data is None or data.empty:
        st.info("Run the CRM pipeline for at least one date to see engagement.")
        return
    data["event_date"] = pd.to_datetime(data["event_date"])
    tiers = sorted(data.client_tier.unique())
    selected = st.multiselect("Client tiers", tiers, default=tiers)
    data = data[data.client_tier.isin(selected)].copy()
    if data.empty:
        return
    total = data.event_count.sum()
    vip = data.loc[data.client_id.eq("VIP_CORP_001"), "event_count"].sum()
    a, b = st.columns(2)
    a.metric("Total events", f"{total:,}")
    b.metric("VIP_CORP_001 traffic share", f"{vip / total:.2%}")
    st.caption("Events by tier and event type")
    st.bar_chart(
        data.pivot_table(
            index="client_tier",
            columns="event_type",
            values="event_count",
            aggfunc="sum",
            fill_value=0,
        )
    )
    data["latency_sum"] = data.avg_api_latency_ms.fillna(0) * data.api_latency_count
    daily = data.groupby("event_date")[
        ["latency_sum", "api_latency_count", "critical_ticket_count"]
    ].sum()
    daily["Average API latency (ms)"] = daily.latency_sum.div(
        daily.api_latency_count.where(daily.api_latency_count > 0)
    )
    st.line_chart(daily[["Average API latency (ms)"]])
    st.line_chart(
        daily[["critical_ticket_count"]].rename(
            columns={"critical_ticket_count": "Critical tickets"}
        )
    )
