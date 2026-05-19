# Architecture

## Layered design

This pipeline follows the **bronze / silver / gold** medallion pattern used at most large retailers.

```
Raw CSV/Parquet  ->  Bronze (as-is)  ->  Silver (cleaned/typed)  ->  Gold (star schema)
                                                                          |
                                                          +---------------+----------------+
                                                          v                                v
                                                   Analytic SQL views                 KPI bundle (JSON)
                                                                                            |
                                                                                            v
                                                                                   LLM daily summary
```

## Star schema

```
                       dim_date
                          |
                          v
   dim_customer  ->  fact_orders  <-  dim_location
                          |
                          v
                  fact_order_items  ->  dim_product
                                              ^
                                              |
                          fact_inventory_snapshot
                                              |
                                              v
                                       dim_location

                   fact_fulfillment  ->  dim_location
                          |
                          v
                     fact_orders
```

**Grain:**
- `fact_orders` — one row per order
- `fact_order_items` — one row per line item
- `fact_inventory_snapshot` — one row per (product, location, snapshot date)
- `fact_fulfillment` — one row per shipment

**Surrogate keys:** integer keys issued in the gold builder (`star_schema.py`). For production, replace `row_number()` with an SCD-aware key issuer or use natural keys + a separate registry table.

## KPI bundle (LLM input)

The LLM never queries the warehouse directly. It receives a JSON bundle so its outputs are grounded in real numbers:

```json
{
  "revenue_daily": [{"order_date": "2026-05-18", "net_revenue": 18244.50, "order_count": 142}, ...],
  "revenue_by_category": [{"category": "Pet Food", "revenue": 41200.00, "units_sold": 880}, ...],
  "top_skus": [...],
  "stockout_risk": [{"sku": "SKU-4471", "days_of_cover": 4.2, "location_name": "DC-DAL"}, ...],
  "fulfillment_sla": [{"location_name": "DC-DAL", "sla_pct": 92.3, "avg_hours": 38.4}, ...],
  "cohorts": [{"cohort_month": "2026-03-01", "month_index": 1, "active_customers": 38}, ...]
}
```

## Why analytic views instead of materialized aggregates

Views keep gold as the single source of truth and let the LLM see fresh numbers every run. If query volume on the dashboard becomes a problem, swap any view to a materialized view with a `REFRESH MATERIALIZED VIEW` step after the gold load.

## Productionizing checklist

- Replace surrogate-key issuer with SCD2-aware logic for `dim_product` and `dim_customer`.
- Move bronze/silver writes to S3 + Iceberg/Delta for time travel.
- Swap CSV ingestion for CDC streams (DMS, Debezium, or vendor feeds).
- Add Great Expectations suites between silver and gold.
- Wire `fact_fulfillment.met_sla` updates into a downstream alerting topic.
- Cache the LLM summary per run_date so re-renders don't re-bill.
