from src.transformation import to_silver
from src.modeling import build_star_schema


def test_build_star_schema_smoke(spark):
    orders = spark.createDataFrame(
        [("ORD-1", "CUST-1", "2026-05-15", "DC-DAL", "delivered", "100.00", "0.00", "5.00", "8.00", 2)],
        schema=(
            "order_id string, customer_id string, order_date string, "
            "location_id string, order_status string, order_amount string, "
            "discount_amount string, shipping_amount string, tax_amount string, "
            "item_count int"
        ),
    )
    items = spark.createDataFrame(
        [("OI-1", "ORD-1", "SKU-1", 2, "20.00", "40.00")],
        schema="order_item_id string, order_id string, sku string, quantity int, unit_price string, line_total string",
    )
    products = spark.createDataFrame(
        [("SKU-1", "Widget", "Household", "Cleaning", "AcmeBrand", "20.00", "10.00")],
        schema="sku string, product_name string, category string, subcategory string, brand string, unit_price string, unit_cost string",
    )
    customers = spark.createDataFrame(
        [("CUST-1", "A", "B", "h", "Austin", "TX", "US", "2025-01-01", "new")],
        schema=(
            "customer_id string, first_name string, last_name string, "
            "email_hash string, city string, state string, country string, "
            "signup_date string, customer_segment string"
        ),
    )
    inv = spark.createDataFrame(
        [("SNAP-1", "2026-05-15", "SKU-1", "DC-DAL", 10, 5, 3)],
        schema=(
            "snapshot_id string, snapshot_date string, sku string, "
            "location_id string, on_hand_qty int, on_order_qty int, safety_stock int"
        ),
    )
    ff = spark.createDataFrame(
        [("FF-1", "ORD-1", "DC-DAL", "2026-05-15 09:00:00", "2026-05-15 18:00:00", None)],
        schema=(
            "fulfillment_id string, order_id string, location_id string, "
            "picked_at string, shipped_at string, delivered_at string"
        ),
    )

    bronze = {
        "orders": orders,
        "order_items": items,
        "products": products,
        "customers": customers,
        "inventory_snapshot": inv,
        "fulfillment": ff,
    }
    silver = to_silver(bronze, sla_hours=48)
    gold = build_star_schema(silver)

    assert gold["dim_product"].count() == 1
    assert gold["dim_customer"].count() == 1
    assert gold["dim_location"].count() == 1
    assert gold["dim_date"].count() == 1
    assert gold["fact_orders"].count() == 1
    assert gold["fact_order_items"].count() == 1

    row = gold["fact_orders"].collect()[0]
    assert row["customer_key"] is not None
    assert row["location_key"] is not None
