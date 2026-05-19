"""Orchestrator: bronze -> silver -> gold -> KPIs -> AI summary."""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

import click

from .ai_insights import generate_daily_summary
from .analytics import compute_kpis
from .config import load_all
from .ingestion import load_bronze
from .modeling import build_star_schema
from .spark_utils import get_spark
from .storage import run_sql_file, write_gold_tables
from .transformation import to_silver


ROOT = Path(__file__).resolve().parents[1]


@click.command()
@click.option(
    "--config",
    "config_path",
    default=str(ROOT / "configs" / "pipeline.yaml"),
    type=click.Path(exists=True, dir_okay=False),
)
@click.option(
    "--skip-views",
    is_flag=True,
    help="Don't re-run analytic view DDL (use if you've already initialized).",
)
@click.option(
    "--skip-ai",
    is_flag=True,
    help="Skip AI summary generation (useful when LLM creds aren't configured).",
)
def main(config_path: str, skip_views: bool, skip_ai: bool) -> int:
    pipe_cfg, db_cfg, llm_cfg = load_all(config_path)
    pipeline_name = pipe_cfg.get("pipeline", {}).get("name", "retail_daily_analytics")
    run_date = pipe_cfg.get("pipeline", {}).get(
        "run_date", datetime.utcnow().strftime("%Y-%m-%d")
    )
    analytics_cfg = pipe_cfg.get("analytics", {}) or {}

    spark = get_spark(app_name=pipeline_name)

    click.echo(f"[{pipeline_name}] Bronze ingestion...")
    bronze = load_bronze(spark, pipe_cfg.get("sources"))
    for name, df in bronze.items():
        click.echo(f"  {name}: {df.count()} rows")

    click.echo(f"[{pipeline_name}] Silver cleaning...")
    silver = to_silver(
        bronze, sla_hours=analytics_cfg.get("fulfillment_sla_hours", 48)
    )

    click.echo(f"[{pipeline_name}] Building star schema (gold)...")
    gold = build_star_schema(silver)

    click.echo(f"[{pipeline_name}] Writing gold tables to Postgres...")
    counts = write_gold_tables(gold, db_cfg, schema="gold")
    for tbl, n in counts.items():
        click.echo(f"  gold.{tbl}: {n} rows")

    if not skip_views:
        click.echo(f"[{pipeline_name}] Creating analytic views...")
        run_sql_file(ROOT / "sql" / "etl" / "02_analytic_views.sql", db_cfg)

    click.echo(f"[{pipeline_name}] Computing KPIs...")
    kpis = compute_kpis(
        db_cfg,
        top_n=10,
        lookback_days=analytics_cfg.get("revenue_lookback_days", 28),
    )

    out_dir = ROOT / "data" / "output"
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"kpi_bundle_{run_date}.json").write_text(
        json.dumps(kpis.to_dict(), indent=2, default=str)
    )

    if skip_ai or not pipe_cfg.get("ai_insights", {}).get("enabled", True):
        click.echo(f"[{pipeline_name}] AI summary skipped.")
        click.echo("Done.")
        return 0

    click.echo(f"[{pipeline_name}] Generating AI daily summary...")
    try:
        summary = generate_daily_summary(
            run_date=run_date,
            kpi_bundle=kpis.to_dict(),
            cfg=llm_cfg,
            max_tokens=pipe_cfg.get("ai_insights", {}).get("max_tokens", 700),
            temperature=pipe_cfg.get("ai_insights", {}).get("temperature", 0.2),
        )
        (out_dir / f"daily_summary_{run_date}.md").write_text(summary)
        click.echo("\n=== Daily AI summary ===\n")
        click.echo(summary)
        click.echo("\n========================\n")
    except Exception as exc:
        click.echo(f"AI summary failed (continuing): {exc}", err=True)

    click.echo("Done.")
    return 0


if __name__ == "__main__":
    sys.exit(main(standalone_mode=False) or 0)
