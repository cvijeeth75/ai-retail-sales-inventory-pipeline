-- ============================================================================
-- Retail Data Warehouse — star schema
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS analytics;

-- ---------------------------------------------------------------------------
-- Dimensions
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key        DATE PRIMARY KEY,
    day_of_week     INT NOT NULL,
    day_name        VARCHAR(16) NOT NULL,
    week_of_year    INT NOT NULL,
    month_num       INT NOT NULL,
    month_name      VARCHAR(16) NOT NULL,
    quarter         INT NOT NULL,
    year            INT NOT NULL,
    is_weekend      BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_product (
    product_key     SERIAL PRIMARY KEY,
    sku             VARCHAR(32) UNIQUE NOT NULL,
    product_name    VARCHAR(255) NOT NULL,
    category        VARCHAR(64) NOT NULL,
    subcategory     VARCHAR(64),
    brand           VARCHAR(64),
    unit_price      NUMERIC(10,2) NOT NULL,
    unit_cost       NUMERIC(10,2),
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    effective_from  TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.dim_customer (
    customer_key    SERIAL PRIMARY KEY,
    customer_id     VARCHAR(32) UNIQUE NOT NULL,
    first_name      VARCHAR(64),
    last_name       VARCHAR(64),
    email_hash      VARCHAR(64),
    city            VARCHAR(64),
    state           VARCHAR(8),
    country         VARCHAR(8),
    signup_date     DATE,
    customer_segment VARCHAR(32)
);

CREATE TABLE IF NOT EXISTS gold.dim_location (
    location_key    SERIAL PRIMARY KEY,
    location_id     VARCHAR(32) UNIQUE NOT NULL,
    location_name   VARCHAR(128) NOT NULL,
    location_type   VARCHAR(32) NOT NULL,  -- store, dc, warehouse
    city            VARCHAR(64),
    state           VARCHAR(8),
    country         VARCHAR(8)
);

-- ---------------------------------------------------------------------------
-- Facts
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS gold.fact_orders (
    order_id        VARCHAR(32) PRIMARY KEY,
    customer_key    INT REFERENCES gold.dim_customer(customer_key),
    order_date_key  DATE REFERENCES gold.dim_date(date_key),
    location_key    INT REFERENCES gold.dim_location(location_key),
    order_status    VARCHAR(32) NOT NULL,
    order_amount    NUMERIC(12,2) NOT NULL,
    discount_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
    shipping_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
    tax_amount      NUMERIC(12,2) NOT NULL DEFAULT 0,
    item_count      INT NOT NULL DEFAULT 0,
    loaded_at       TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_orders_date     ON gold.fact_orders(order_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_customer ON gold.fact_orders(customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_location ON gold.fact_orders(location_key);

CREATE TABLE IF NOT EXISTS gold.fact_order_items (
    order_item_id   VARCHAR(48) PRIMARY KEY,
    order_id        VARCHAR(32) REFERENCES gold.fact_orders(order_id),
    product_key     INT REFERENCES gold.dim_product(product_key),
    quantity        INT NOT NULL,
    unit_price      NUMERIC(10,2) NOT NULL,
    line_total      NUMERIC(12,2) NOT NULL,
    loaded_at       TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_items_order   ON gold.fact_order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_fact_items_product ON gold.fact_order_items(product_key);

CREATE TABLE IF NOT EXISTS gold.fact_inventory_snapshot (
    snapshot_id     VARCHAR(48) PRIMARY KEY,
    snapshot_date_key DATE REFERENCES gold.dim_date(date_key),
    product_key     INT REFERENCES gold.dim_product(product_key),
    location_key    INT REFERENCES gold.dim_location(location_key),
    on_hand_qty     INT NOT NULL,
    on_order_qty    INT NOT NULL DEFAULT 0,
    safety_stock    INT NOT NULL DEFAULT 0,
    loaded_at       TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_inv_date     ON gold.fact_inventory_snapshot(snapshot_date_key);
CREATE INDEX IF NOT EXISTS idx_inv_product  ON gold.fact_inventory_snapshot(product_key);
CREATE INDEX IF NOT EXISTS idx_inv_location ON gold.fact_inventory_snapshot(location_key);

CREATE TABLE IF NOT EXISTS gold.fact_fulfillment (
    fulfillment_id  VARCHAR(48) PRIMARY KEY,
    order_id        VARCHAR(32) REFERENCES gold.fact_orders(order_id),
    location_key    INT REFERENCES gold.dim_location(location_key),
    picked_at       TIMESTAMP,
    shipped_at      TIMESTAMP,
    delivered_at    TIMESTAMP,
    fulfillment_hours NUMERIC(8,2),
    met_sla         BOOLEAN,
    loaded_at       TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fulfill_order    ON gold.fact_fulfillment(order_id);
CREATE INDEX IF NOT EXISTS idx_fulfill_location ON gold.fact_fulfillment(location_key);
