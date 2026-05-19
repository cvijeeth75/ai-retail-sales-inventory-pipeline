"""Warehouse I/O: write gold tables to Postgres, run SQL files.

Strategy: convert each Spark DataFrame to pandas and bulk-load via
SQLAlchemy. Avoids the Postgres JDBC driver dependency (which otherwise
needs spark.jars.packages plus a reachable Maven repo at runtime). For
portfolio-scale data, this is faster to stand up and easier to debug.
Swap in JDBC if/when data volumes warrant it.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame
from sqlalchemy import create_engine, text

from ..config import DBConfig


# Order matters: dims before facts so FK references resolve.
_WRITE_ORDER = [
    "dim_date",
    "dim_product",
    "dim_customer",
    "dim_location",
    "fact_orders",
    "fact_order_items",
    "fact_inventory_snapshot",
    "fact_fulfillment",
]


def _truncate_in_dep_order(engine, schema: str) -> None:
    """Truncate facts first, then dims, so FK constraints don't block."""
    with engine.begin() as conn:
        for tbl in reversed(_WRITE_ORDER):
            conn.execute(
                text(f"TRUNCATE TABLE {schema}.{tbl} RESTART IDENTITY CASCADE")
            )


def write_gold_tables(
    tables: dict[str, DataFrame], db: DBConfig, schema: str = "gold"
) -> dict[str, int]:
    """Load each gold Spark DataFrame into Postgres via pandas/SQLAlchemy."""
    engine = create_engine(db.sqlalchemy_url, future=True)
    _truncate_in_dep_order(engine, schema)

    counts: dict[str, int] = {}
    for name in _WRITE_ORDER:
        sdf = tables.get(name)
        if sdf is None:
            continue
        pdf = sdf.toPandas()
        counts[name] = len(pdf)
        if pdf.empty:
            continue
        pdf.to_sql(
            name=name,
            con=engine,
            schema=schema,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=500,
        )
    return counts


def run_sql_file(path: str | Path, db: DBConfig) -> None:
    """Execute a SQL script file."""
    engine = create_engine(db.sqlalchemy_url, future=True)
    sql = Path(path).read_text()
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))
