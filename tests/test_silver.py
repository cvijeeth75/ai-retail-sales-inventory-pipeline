from decimal import Decimal

from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.transformation import to_silver


ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("order_date", StringType()),
        StructField("location_id", StringType()),
        StructField("order_status", StringType()),
        StructField("order_amount", StringType()),
        StructField("discount_amount", StringType(), nullable=True),
        StructField("shipping_amount", StringType()),
        StructField("tax_amount", StringType()),
        StructField("item_count", IntegerType()),
    ]
)

FF_SCHEMA = StructType(
    [
        StructField("fulfillment_id", StringType()),
        StructField("order_id", StringType()),
        StructField("location_id", StringType()),
        StructField("picked_at", StringType()),
        StructField("shipped_at", StringType()),
        StructField("delivered_at", StringType(), nullable=True),
    ]
)


def _empty(spark, schema_str: str):
    return spark.createDataFrame([], schema=schema_str)


def test_orders_cleaned(spark):
    orders = spark.createDataFrame(
        [
            ("ord-1 ", "cust-1", "2026-05-15", "DC-DAL", "DELIVERED", "100.00", None,    "5.00", "8.00", 2),
            ("ord-1 ", "cust-1", "2026-05-15", "DC-DAL", "delivered", "100.00", "0.00",  "5.00", "8.00", 2),  # dup
            ("ord-2",  "cust-2", "2026-05-15", "DC-DAL", "pending",   "50.00",  "0.00",  "5.00", "4.00", 1),
        ],
        schema=ORDERS_SCHEMA,
    )
    silver = to_silver(
        {
            "orders": orders,
            "order_items": _empty(spark, "order_item_id string, order_id string, sku string, quantity int, unit_price string, line_total string"),
            "products": _empty(spark, "sku string, product_name string, category string, subcategory string, brand string, unit_price string, unit_cost string"),
            "customers": _empty(spark, "customer_id string, first_name string, last_name string, email_hash string, city string, state string, country string, signup_date string, customer_segment string"),
            "inventory_snapshot": _empty(spark, "snapshot_id string, snapshot_date string, sku string, location_id string, on_hand_qty int, on_order_qty int, safety_stock int"),
            "fulfillment": _empty(spark, "fulfillment_id string, order_id string, location_id string, picked_at string, shipped_at string, delivered_at string"),
        }
    )
    out = silver["orders"]
    rows = {r["order_id"]: r for r in out.collect()}
    assert "ord-1" in rows
    assert rows["ord-1"]["order_status"] == "delivered"
    assert rows["ord-1"]["discount_amount"] == Decimal("0.00")
    assert out.count() == 2  # dedup worked


def test_fulfillment_sla_flag(spark):
    df = spark.createDataFrame(
        [
            ("ff-1", "ord-1", "DC-DAL", "2026-05-15 09:00:00", "2026-05-15 18:00:00", None),
            ("ff-2", "ord-2", "DC-DAL", "2026-05-15 09:00:00", "2026-05-19 09:00:00", None),
        ],
        schema=FF_SCHEMA,
    )
    silver = to_silver(
        {
            "orders":             _empty(spark, "order_id string, customer_id string, order_date string, location_id string, order_status string, order_amount string, discount_amount string, shipping_amount string, tax_amount string, item_count int"),
            "order_items":        _empty(spark, "order_item_id string, order_id string, sku string, quantity int, unit_price string, line_total string"),
            "products":           _empty(spark, "sku string, product_name string, category string, subcategory string, brand string, unit_price string, unit_cost string"),
            "customers":          _empty(spark, "customer_id string, first_name string, last_name string, email_hash string, city string, state string, country string, signup_date string, customer_segment string"),
            "inventory_snapshot": _empty(spark, "snapshot_id string, snapshot_date string, sku string, location_id string, on_hand_qty int, on_order_qty int, safety_stock int"),
            "fulfillment":        df,
        },
        sla_hours=48,
    )
    rows = {r["fulfillment_id"]: r for r in silver["fulfillment"].collect()}
    assert rows["ff-1"]["met_sla"] is True
    assert rows["ff-2"]["met_sla"] is False
    assert rows["ff-1"]["fulfillment_hours"] == 9.0
