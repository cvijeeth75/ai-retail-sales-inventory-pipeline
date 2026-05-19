"""Silver layer: type-safety, deduplication, basic cleaning."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T


def _clean_orders(df: DataFrame) -> DataFrame:
    return (
        df.dropDuplicates(["order_id"])
        .withColumn("order_id", F.trim(F.col("order_id").cast(T.StringType())))
        .withColumn("customer_id", F.trim(F.col("customer_id").cast(T.StringType())))
        .withColumn("order_date", F.to_date("order_date"))
        .withColumn("location_id", F.trim(F.col("location_id").cast(T.StringType())))
        .withColumn("order_status", F.lower(F.trim(F.col("order_status"))))
        .withColumn("order_amount", F.col("order_amount").cast(T.DecimalType(12, 2)))
        .withColumn("discount_amount", F.coalesce(F.col("discount_amount"), F.lit(0)).cast(T.DecimalType(12, 2)))
        .withColumn("shipping_amount", F.coalesce(F.col("shipping_amount"), F.lit(0)).cast(T.DecimalType(12, 2)))
        .withColumn("tax_amount", F.coalesce(F.col("tax_amount"), F.lit(0)).cast(T.DecimalType(12, 2)))
        .withColumn("item_count", F.col("item_count").cast(T.IntegerType()))
        .filter(F.col("order_id").isNotNull())
    )


def _clean_order_items(df: DataFrame) -> DataFrame:
    return (
        df.dropDuplicates(["order_item_id"])
        .withColumn("order_item_id", F.trim(F.col("order_item_id").cast(T.StringType())))
        .withColumn("order_id", F.trim(F.col("order_id").cast(T.StringType())))
        .withColumn("sku", F.trim(F.col("sku").cast(T.StringType())))
        .withColumn("quantity", F.col("quantity").cast(T.IntegerType()))
        .withColumn("unit_price", F.col("unit_price").cast(T.DecimalType(10, 2)))
        .withColumn("line_total", F.col("line_total").cast(T.DecimalType(12, 2)))
        .filter(F.col("quantity") > 0)
    )


def _clean_products(df: DataFrame) -> DataFrame:
    return (
        df.dropDuplicates(["sku"])
        .withColumn("sku", F.trim(F.col("sku")))
        .withColumn("category", F.trim(F.col("category")))
        .withColumn("unit_price", F.col("unit_price").cast(T.DecimalType(10, 2)))
        .withColumn("unit_cost", F.col("unit_cost").cast(T.DecimalType(10, 2)))
    )


def _clean_customers(df: DataFrame) -> DataFrame:
    return (
        df.dropDuplicates(["customer_id"])
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("signup_date", F.to_date("signup_date"))
        .withColumn("customer_segment", F.lower(F.trim(F.col("customer_segment"))))
    )


def _clean_inventory(df: DataFrame) -> DataFrame:
    return (
        df.dropDuplicates(["snapshot_id"])
        .withColumn("snapshot_date", F.to_date("snapshot_date"))
        .withColumn("sku", F.trim(F.col("sku")))
        .withColumn("location_id", F.trim(F.col("location_id")))
        .withColumn("on_hand_qty", F.col("on_hand_qty").cast(T.IntegerType()))
        .withColumn("on_order_qty", F.coalesce(F.col("on_order_qty"), F.lit(0)).cast(T.IntegerType()))
        .withColumn("safety_stock", F.coalesce(F.col("safety_stock"), F.lit(0)).cast(T.IntegerType()))
    )


def _clean_fulfillment(df: DataFrame, sla_hours: int = 48) -> DataFrame:
    cleaned = (
        df.dropDuplicates(["fulfillment_id"])
        .withColumn("fulfillment_id", F.trim(F.col("fulfillment_id")))
        .withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("location_id", F.trim(F.col("location_id")))
        .withColumn("picked_at", F.to_timestamp("picked_at"))
        .withColumn("shipped_at", F.to_timestamp("shipped_at"))
        .withColumn("delivered_at", F.to_timestamp("delivered_at"))
    )
    return cleaned.withColumn(
        "fulfillment_hours",
        F.when(
            F.col("shipped_at").isNotNull() & F.col("picked_at").isNotNull(),
            (F.col("shipped_at").cast("long") - F.col("picked_at").cast("long")) / 3600.0,
        ),
    ).withColumn(
        "met_sla",
        F.when(F.col("fulfillment_hours").isNotNull(), F.col("fulfillment_hours") <= sla_hours),
    )


_CLEANERS = {
    "orders": _clean_orders,
    "order_items": _clean_order_items,
    "products": _clean_products,
    "customers": _clean_customers,
    "inventory_snapshot": _clean_inventory,
}


def to_silver(
    bronze: dict[str, DataFrame], sla_hours: int = 48
) -> dict[str, DataFrame]:
    silver: dict[str, DataFrame] = {}
    for name, df in bronze.items():
        if name in _CLEANERS:
            silver[name] = _CLEANERS[name](df)
        elif name == "fulfillment":
            silver[name] = _clean_fulfillment(df, sla_hours=sla_hours)
        else:
            silver[name] = df
    return silver
