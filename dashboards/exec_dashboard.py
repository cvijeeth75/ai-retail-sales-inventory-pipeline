"""Retail exec dashboard with the AI daily summary up top."""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT))
from src.config import DBConfig  # noqa: E402

st.set_page_config(page_title="Retail Analytics — Daily Brief", layout="wide")

db = DBConfig()
engine = create_engine(db.sqlalchemy_url, future=True)

st.title("Retail Analytics — Daily Brief")
st.caption("Star schema → KPIs → AI-generated executive summary.")

# AI summary (if present in data/output)
out_dir = ROOT / "data" / "output"
summary_files = sorted(out_dir.glob("daily_summary_*.md"), reverse=True) if out_dir.exists() else []
if summary_files:
    latest = summary_files[0]
    run_date = latest.stem.replace("daily_summary_", "")
    st.subheader(f"AI Briefing — {run_date}")
    st.markdown(latest.read_text())
else:
    st.info("No AI summary file yet. Run `python -m src.run_pipeline` to generate one.")

st.divider()

# KPI strip
with engine.begin() as conn:
    kpis = conn.execute(
        text(
            """
            SELECT
                COALESCE(SUM(order_amount - discount_amount), 0) AS net_revenue,
                COUNT(*)                                          AS orders,
                COALESCE(AVG(order_amount), 0)                    AS aov,
                COUNT(DISTINCT customer_key)                      AS customers
            FROM gold.fact_orders
            WHERE order_date_key >= CURRENT_DATE - INTERVAL '7 days'
              AND order_status NOT IN ('cancelled')
            """
        )
    ).fetchone()

c1, c2, c3, c4 = st.columns(4)
c1.metric("Net revenue (7d)", f"${(kpis[0] or 0):,.0f}")
c2.metric("Orders (7d)", int(kpis[1] or 0))
c3.metric("AOV (7d)", f"${(kpis[2] or 0):,.2f}")
c4.metric("Customers (7d)", int(kpis[3] or 0))

st.divider()

# Revenue trend
rev_df = pd.read_sql(
    text("SELECT * FROM analytics.v_revenue_daily ORDER BY order_date"), engine
)
if not rev_df.empty:
    st.subheader("Daily revenue")
    fig = px.line(rev_df, x="order_date", y="net_revenue", markers=True)
    st.plotly_chart(fig, use_container_width=True)

# Revenue by category
cat_df = pd.read_sql(
    text(
        """
        SELECT category, SUM(revenue) AS revenue
        FROM analytics.v_revenue_by_category
        GROUP BY category
        ORDER BY revenue DESC
        """
    ),
    engine,
)

left, right = st.columns(2)
with left:
    st.subheader("Revenue by category")
    if not cat_df.empty:
        st.plotly_chart(
            px.bar(cat_df, x="category", y="revenue"), use_container_width=True
        )

with right:
    st.subheader("Top SKUs")
    top_df = pd.read_sql(text("SELECT * FROM analytics.v_top_skus LIMIT 10"), engine)
    st.dataframe(top_df, use_container_width=True, hide_index=True)

st.divider()

# Stockout risk
st.subheader("Stockout risk — next 7 days")
stock_df = pd.read_sql(
    text(
        """
        SELECT * FROM analytics.v_stockout_risk
        WHERE stockout_risk_7d = TRUE
        ORDER BY days_of_cover ASC NULLS LAST
        """
    ),
    engine,
)
if stock_df.empty:
    st.success("No SKUs flagged for stockout risk in the next 7 days.")
else:
    st.dataframe(stock_df, use_container_width=True, hide_index=True)

st.divider()

# Fulfillment SLA
st.subheader("Fulfillment SLA by location")
sla_df = pd.read_sql(text("SELECT * FROM analytics.v_fulfillment_sla"), engine)
if not sla_df.empty:
    st.dataframe(sla_df, use_container_width=True, hide_index=True)
    fig_sla = px.bar(sla_df, x="location_name", y="sla_pct", title="On-time %")
    fig_sla.add_hline(y=95, line_dash="dash", annotation_text="Target 95%")
    st.plotly_chart(fig_sla, use_container_width=True)
