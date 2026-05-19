# AI Retail Sales & Inventory Analytics Pipeline

An end-to-end retail/e-commerce data pipeline that ingests orders, products, customers, inventory, and fulfillment events, models them into a star schema, computes business KPIs (revenue trends, top SKUs, stockout risk, fulfillment SLA), and uses an LLM to produce a daily plain-English business summary for ops leadership.

Built for the kind of work data engineers do at Walmart, Chewy, Target, Amazon, and Shopify-adjacent retailers.

---

## Why this project exists

Retail ops teams don't want another dashboard. They want the dashboard *and* the paragraph at the top that says: "Revenue is up 8% week-over-week driven by Pet Food; 12 SKUs are projected to stock out in the next 7 days; fulfillment SLA dropped 4 points in the Dallas DC." This pipeline produces both.

---

## What it does

1. **Ingest** raw orders, order_items, products, customers, inventory snapshots, and fulfillment events from CSV/Parquet (S3-ready).
2. **Clean & transform** with PySpark — type-safety, deduplication, late-arriving-data handling.
3. **Model** into a Kimball-style star schema: `fact_orders`, `fact_order_items`, `fact_inventory_snapshot`, `fact_fulfillment`, plus dimensions for product, customer, date, and location.
4. **Compute** business KPIs through SQL/PySpark: revenue trends, top SKUs, customer cohorts, stockout risk forecast, fulfillment SLA.
5. **Generate** an AI-powered daily summary via Amazon Bedrock or OpenAI (LangChain) that explains the *why* behind the numbers.
6. **Surface** everything on a Streamlit dashboard with the AI summary at the top.

---

## Architecture

```
                                +-------------------+
   CSV / Parquet / S3 --------->|   Bronze (raw)    |
   (orders, items, products,    +---------+---------+
    customers, inventory,                 |
    fulfillment)                          v
                                +-------------------+
                                |  Silver (cleaned, |
                                |  deduped, typed)  |
                                +---------+---------+
                                          |
                                          v
                                +-------------------+
                                |  Gold (star schema|
                                |  facts + dims)    |
                                +---------+---------+
                                          |
                  +-----------------------+----------------------+
                  v                       v                      v
        +-------------------+   +-------------------+   +-------------------+
        | Analytics queries |   | Stockout risk     |   | Fulfillment SLA   |
        | (revenue, top SKU,|   | forecast (7-day)  |   | metrics by DC     |
        |  cohorts)         |   |                   |   |                   |
        +---------+---------+   +---------+---------+   +---------+---------+
                  +-----------------------+----------------------+
                                          |
                                          v
                                +-------------------+
                                | AI insight engine |
                                | (Bedrock/OpenAI)  |
                                +---------+---------+
                                          |
                                          v
                                +-------------------+
                                | Streamlit         |
                                | exec dashboard    |
                                +-------------------+
```

---

## Tech stack

| Layer | Tool |
|---|---|
| Language | Python 3.11 |
| Compute | PySpark 3.5 |
| Warehouse | PostgreSQL 15 (Snowflake/Redshift compatible) |
| Orchestration | Airflow 2.x (DAG included) + GitHub Actions fallback |
| LLM | Amazon Bedrock (Claude) or OpenAI |
| Orchestration of LLM calls | LangChain |
| Dashboard | Streamlit + Plotly |
| Tests | pytest |

---

## Quickstart

```bash
git clone https://github.com/<you>/ai-retail-sales-inventory-pipeline.git
cd ai-retail-sales-inventory-pipeline

python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Python 3.12 users only: PySpark 3.5 still imports distutils. Run:
#   pip install "setuptools<81"
# Python 3.11 users can skip this.

cp .env.example .env
# fill in DB creds and (optionally) BEDROCK_REGION or OPENAI_API_KEY

docker compose up -d                 # Postgres + Adminer
python -m src.run_pipeline --config configs/pipeline.yaml

streamlit run dashboards/exec_dashboard.py
```

To run without LLM credentials (KPIs still compute, the AI summary step is skipped):

```bash
python -m src.run_pipeline --config configs/pipeline.yaml --skip-ai
```

Optional — install Airflow only if you want to run the DAG locally:

```bash
pip install -r requirements-airflow.txt
```

---

## Repo layout

```
ai-retail-sales-inventory-pipeline/
├── src/
│   ├── ingestion/       # bronze layer readers
│   ├── transformation/  # bronze -> silver cleaning
│   ├── modeling/        # silver -> gold star schema
│   ├── analytics/       # KPI computations
│   ├── ai_insights/     # LangChain daily summary chain
│   └── storage/         # Postgres I/O
├── sql/
│   ├── ddl/             # star schema DDL
│   └── etl/             # SQL transforms & analytic views
├── airflow/dags/        # DAG definition
├── configs/
├── dashboards/          # Streamlit
├── tests/
├── data/sample/         # synthetic retail data
└── .github/workflows/
```

---

## What the AI daily summary looks like

> **2026-05-18 — daily retail snapshot**
>
> Revenue rose 8.4% week-over-week to $182,440, with **Pet Food** (+19%) and **Household** (+11%) leading the gain; **Electronics** declined 6% on the back of two SKUs going out of stock mid-week. **12 SKUs are projected to stock out within 7 days** at current sell-through, concentrated in the Dallas DC — reorder action recommended on SKUs 4471, 4488, 5102, and 5117 first. Fulfillment SLA dropped from 96.1% to 92.3% in Dallas; East and West DCs held above 95%. Customer cohort from March 2026 is showing a healthy 38% second-order rate, up 4 points versus February.

The prompt and chain are in [`src/ai_insights/daily_summary.py`](src/ai_insights/daily_summary.py).

---

## Resume bullet language

> Built an end-to-end retail analytics pipeline ingesting orders, inventory, and fulfillment events into a Kimball-style star schema using PySpark and Postgres, computing revenue, cohort, stockout-risk, and SLA KPIs, and generating LLM-powered daily executive summaries via Amazon Bedrock and LangChain. Orchestrated with Airflow; surfaced through a Streamlit exec dashboard.

---

## License

MIT. See [LICENSE](LICENSE).
