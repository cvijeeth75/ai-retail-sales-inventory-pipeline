"""Run business KPIs against the warehouse and bundle the results.

The KPI bundle is the structured payload handed to the AI insight engine
so the LLM has concrete numbers to summarize instead of hallucinating.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pandas as pd
from sqlalchemy import create_engine, text

from ..config import DBConfig


@dataclass
class KPIBundle:
    revenue_daily: list[dict[str, Any]] = field(default_factory=list)
    revenue_by_category: list[dict[str, Any]] = field(default_factory=list)
    top_skus: list[dict[str, Any]] = field(default_factory=list)
    stockout_risk: list[dict[str, Any]] = field(default_factory=list)
    fulfillment_sla: list[dict[str, Any]] = field(default_factory=list)
    cohorts: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "revenue_daily": self.revenue_daily,
            "revenue_by_category": self.revenue_by_category,
            "top_skus": self.top_skus,
            "stockout_risk": self.stockout_risk,
            "fulfillment_sla": self.fulfillment_sla,
            "cohorts": self.cohorts,
        }


def _records(engine, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
    df = pd.read_sql(text(sql), engine, params=params or {})
    return df.to_dict(orient="records")


def compute_kpis(db: DBConfig, top_n: int = 10, lookback_days: int = 28) -> KPIBundle:
    engine = create_engine(db.sqlalchemy_url, future=True)

    return KPIBundle(
        revenue_daily=_records(
            engine,
            """
            SELECT * FROM analytics.v_revenue_daily
            WHERE order_date >= CURRENT_DATE - (:lb || ' days')::interval
            ORDER BY order_date
            """,
            {"lb": lookback_days},
        ),
        revenue_by_category=_records(
            engine,
            """
            SELECT category, SUM(revenue) AS revenue, SUM(units_sold) AS units_sold
            FROM analytics.v_revenue_by_category
            WHERE order_date >= CURRENT_DATE - (:lb || ' days')::interval
            GROUP BY category
            ORDER BY revenue DESC
            """,
            {"lb": lookback_days},
        ),
        top_skus=_records(
            engine,
            "SELECT * FROM analytics.v_top_skus LIMIT :n",
            {"n": top_n},
        ),
        stockout_risk=_records(
            engine,
            """
            SELECT * FROM analytics.v_stockout_risk
            WHERE stockout_risk_7d = TRUE
            ORDER BY days_of_cover ASC NULLS LAST
            LIMIT 25
            """,
        ),
        fulfillment_sla=_records(engine, "SELECT * FROM analytics.v_fulfillment_sla"),
        cohorts=_records(
            engine,
            """
            SELECT * FROM analytics.v_customer_cohorts
            WHERE cohort_month >= CURRENT_DATE - INTERVAL '6 months'
            """,
        ),
    )
