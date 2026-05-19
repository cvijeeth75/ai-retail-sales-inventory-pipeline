-- ============================================================================
-- Analytic views: KPIs computed on the gold layer
-- ============================================================================

CREATE OR REPLACE VIEW analytics.v_revenue_daily AS
SELECT
    fo.order_date_key                              AS order_date,
    SUM(fo.order_amount)                           AS gross_revenue,
    SUM(fo.discount_amount)                        AS total_discounts,
    SUM(fo.order_amount - fo.discount_amount)      AS net_revenue,
    COUNT(*)                                       AS order_count,
    COUNT(DISTINCT fo.customer_key)                AS distinct_customers,
    SUM(fo.order_amount) / NULLIF(COUNT(*), 0)     AS avg_order_value
FROM gold.fact_orders fo
WHERE fo.order_status NOT IN ('cancelled')
GROUP BY fo.order_date_key
ORDER BY fo.order_date_key;


CREATE OR REPLACE VIEW analytics.v_revenue_by_category AS
SELECT
    fo.order_date_key                              AS order_date,
    dp.category                                    AS category,
    SUM(foi.line_total)                            AS revenue,
    SUM(foi.quantity)                              AS units_sold
FROM gold.fact_order_items foi
JOIN gold.fact_orders fo ON foi.order_id = fo.order_id
JOIN gold.dim_product dp ON foi.product_key = dp.product_key
WHERE fo.order_status NOT IN ('cancelled')
GROUP BY fo.order_date_key, dp.category;


CREATE OR REPLACE VIEW analytics.v_top_skus AS
SELECT
    dp.sku,
    dp.product_name,
    dp.category,
    SUM(foi.quantity)   AS units_sold,
    SUM(foi.line_total) AS revenue
FROM gold.fact_order_items foi
JOIN gold.fact_orders fo ON foi.order_id = fo.order_id
JOIN gold.dim_product dp ON foi.product_key = dp.product_key
WHERE fo.order_status NOT IN ('cancelled')
GROUP BY dp.sku, dp.product_name, dp.category
ORDER BY revenue DESC;


CREATE OR REPLACE VIEW analytics.v_stockout_risk AS
WITH sell_rate AS (
    SELECT
        foi.product_key,
        SUM(foi.quantity) * 1.0 / GREATEST(COUNT(DISTINCT fo.order_date_key), 1) AS daily_units
    FROM gold.fact_order_items foi
    JOIN gold.fact_orders fo ON foi.order_id = fo.order_id
    WHERE fo.order_date_key >= CURRENT_DATE - INTERVAL '28 days'
      AND fo.order_status NOT IN ('cancelled')
    GROUP BY foi.product_key
),
latest_inv AS (
    SELECT DISTINCT ON (product_key, location_key)
        product_key, location_key, on_hand_qty, on_order_qty, safety_stock, snapshot_date_key
    FROM gold.fact_inventory_snapshot
    ORDER BY product_key, location_key, snapshot_date_key DESC
)
SELECT
    dp.sku,
    dp.product_name,
    dp.category,
    dl.location_name,
    li.on_hand_qty,
    li.on_order_qty,
    sr.daily_units,
    CASE
        WHEN sr.daily_units > 0
        THEN ROUND((li.on_hand_qty / sr.daily_units)::numeric, 1)
        ELSE NULL
    END AS days_of_cover,
    (sr.daily_units > 0 AND li.on_hand_qty / sr.daily_units <= 7) AS stockout_risk_7d
FROM latest_inv li
JOIN gold.dim_product dp  ON li.product_key  = dp.product_key
JOIN gold.dim_location dl ON li.location_key = dl.location_key
LEFT JOIN sell_rate sr    ON li.product_key  = sr.product_key
ORDER BY days_of_cover NULLS LAST;


CREATE OR REPLACE VIEW analytics.v_fulfillment_sla AS
SELECT
    dl.location_name,
    COUNT(*)                                                              AS shipments,
    SUM(CASE WHEN ff.met_sla THEN 1 ELSE 0 END)                           AS on_time,
    ROUND(
        100.0 * SUM(CASE WHEN ff.met_sla THEN 1 ELSE 0 END) / COUNT(*),
        2
    )                                                                     AS sla_pct,
    ROUND(AVG(ff.fulfillment_hours)::numeric, 2)                          AS avg_hours
FROM gold.fact_fulfillment ff
JOIN gold.dim_location dl ON ff.location_key = dl.location_key
WHERE ff.shipped_at IS NOT NULL
GROUP BY dl.location_name
ORDER BY sla_pct DESC;


CREATE OR REPLACE VIEW analytics.v_customer_cohorts AS
WITH first_orders AS (
    SELECT
        customer_key,
        MIN(order_date_key) AS first_order_date,
        DATE_TRUNC('month', MIN(order_date_key)) AS cohort_month
    FROM gold.fact_orders
    WHERE order_status NOT IN ('cancelled')
    GROUP BY customer_key
),
order_months AS (
    SELECT
        fo.customer_key,
        DATE_TRUNC('month', fo.order_date_key) AS order_month
    FROM gold.fact_orders fo
    WHERE fo.order_status NOT IN ('cancelled')
)
SELECT
    fc.cohort_month,
    om.order_month,
    COUNT(DISTINCT om.customer_key) AS active_customers,
    EXTRACT(MONTH FROM AGE(om.order_month, fc.cohort_month))::int AS month_index
FROM first_orders fc
JOIN order_months om ON fc.customer_key = om.customer_key
GROUP BY fc.cohort_month, om.order_month
ORDER BY fc.cohort_month, om.order_month;
