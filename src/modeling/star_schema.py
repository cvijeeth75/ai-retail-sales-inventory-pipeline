"""Gold layer: build star schema dims + facts from silver DataFrames.

Surrogate keys are integers assigned via row_number() over a deterministic
business key. For the sample-sized portfolio dataset this is stable across
reruns. Production would replace with an SCD2-aware key issuer.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def _build_dim_date(spark: SparkSession, *date_sources: tuple[DataFrame, str]) -> DataFrame:
    """Collect every distinct date from the provided (df, column) pairs and build the date dim."""
    distinct_dates: set = set()
    for df, col_name in date_sources:
        if df is None or col_name not in df.columns:
            continue
        rows = df.select(F.col(col_name).alias("d")).where(F.col("d").isNotNull()).distinct().collect()
        for r in rows:
            if r["d"] is not None:
                distinct_dates.add(r["d"])

    if not distinct_dates:
        # Empty schema-only frame so writes don't crash
        return spark.createDataFrame(
            [],
            schema="date_key date, day_of_week int, day_name string, "
            "week_of_year int, month_num int, month_name string, "
            "quarter int, year int, is_weekend boolean",
        )

    df = spark.createDataFrame([Row(date_key=d) for d in distinct_dates])
    return (
        df.withColumn("day_of_week", F.dayofweek("date_key"))
        .withColumn("day_name", F.date_format("date_key", "EEEE"))
        .withColumn("week_of_year", F.weekofyear("date_key"))
        .withColumn("month_num", F.month("date_key"))
        .withColumn("month_name", F.date_format("date_key", "MMMM"))
        .withColumn("quarter", F.quarter("date_key"))
        .withColumn("year", F.year("date_key"))
        .withColumn("is_weekend", F.dayofweek("date_key").isin(1, 7))
    )


def _add_surrogate_key(df: DataFrame, business_key: str, sk_name: str) -> DataFrame:
    """Issue a deterministic integer key. Uses a constant partition to silence
    the Spark warning about unpartitioned windows; fine at portfolio scale."""
    w = Window.partitionBy(F.lit(1)).orderBy(business_key)
    return df.withColumn(sk_name, F.row_number().over(w))


def _build_dim_product(products: DataFrame) -> DataFrame:
    base = products.select(
        "sku", "product_name", "category", "subcategory", "brand", "unit_price", "unit_cost"
    )
    return (
        _add_surrogate_key(base, "sku", "product_key")
        .withColumn("is_active", F.lit(True))
        .withColumn("effective_from", F.current_timestamp())
    )


def _build_dim_customer(customers: DataFrame) -> DataFrame:
    base = customers.select(
        "customer_id", "first_name", "last_name", "email_hash",
        "city", "state", "country", "signup_date", "customer_segment",
    )
    return _add_surrogate_key(base, "customer_id", "customer_key")


def _build_dim_location(orders: DataFrame, fulfillment: DataFrame, inventory: DataFrame) -> DataFrame:
    parts = []
    for df in (orders, fulfillment, inventory):
        if df is not None and "location_id" in df.columns:
            parts.append(df.select("location_id"))
    if not parts:
        # build a minimal empty frame
        spark = orders.sparkSession if orders is not None else fulfillment.sparkSession
        return spark.createDataFrame([], schema="location_id string, location_key int")

    locs = parts[0]
    for p in parts[1:]:
        locs = locs.unionByName(p)
    locs = locs.where(F.col("location_id").isNotNull()).dropDuplicates()
    locs = (
        locs.withColumn("location_type", F.lit("dc"))
        .withColumn("location_name", F.col("location_id"))
        .withColumn("city", F.lit(None).cast("string"))
        .withColumn("state", F.lit(None).cast("string"))
        .withColumn("country", F.lit("US"))
    )
    return _add_surrogate_key(locs, "location_id", "location_key")


def build_star_schema(silver: dict[str, DataFrame]) -> dict[str, DataFrame]:
    orders = silver["orders"]
    order_items = silver["order_items"]
    products = silver["products"]
    customers = silver["customers"]
    inventory = silver["inventory_snapshot"]
    fulfillment = silver["fulfillment"]
    spark = orders.sparkSession

    dim_date = _build_dim_date(
        spark,
        (orders, "order_date"),
        (inventory, "snapshot_date"),
    )
    dim_product = _build_dim_product(products)
    dim_customer = _build_dim_customer(customers)
    dim_location = _build_dim_location(orders, fulfillment, inventory)

    fact_orders = (
        orders.join(dim_customer.select("customer_id", "customer_key"), "customer_id", "left")
        .join(dim_location.select("location_id", "location_key"), "location_id", "left")
        .select(
            "order_id",
            "customer_key",
            F.col("order_date").alias("order_date_key"),
            "location_key",
            "order_status",
            "order_amount",
            "discount_amount",
            "shipping_amount",
            "tax_amount",
            "item_count",
        )
    )

    fact_order_items = (
        order_items.join(dim_product.select("sku", "product_key"), "sku", "left")
        .select(
            "order_item_id",
            "order_id",
            "product_key",
            "quantity",
            "unit_price",
            "line_total",
        )
    )

    fact_inventory = (
        inventory.join(dim_product.select("sku", "product_key"), "sku", "left")
        .join(dim_location.select("location_id", "location_key"), "location_id", "left")
        .select(
            "snapshot_id",
            F.col("snapshot_date").alias("snapshot_date_key"),
            "product_key",
            "location_key",
            "on_hand_qty",
            "on_order_qty",
            "safety_stock",
        )
    )

    fact_fulfillment = (
        fulfillment.join(dim_location.select("location_id", "location_key"), "location_id", "left")
        .select(
            "fulfillment_id",
            "order_id",
            "location_key",
            "picked_at",
            "shipped_at",
            "delivered_at",
            "fulfillment_hours",
            "met_sla",
        )
    )

    return {
        "dim_date": dim_date,
        "dim_product": dim_product,
        "dim_customer": dim_customer,
        "dim_location": dim_location,
        "fact_orders": fact_orders,
        "fact_order_items": fact_order_items,
        "fact_inventory_snapshot": fact_inventory,
        "fact_fulfillment": fact_fulfillment,
    }
