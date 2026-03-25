"""
Silver layer — cleansed and validated orders.

Reads from orders_bronze, drops duplicates, casts types, filters out
cancelled orders, and enforces non-null expectations.

Note: dropDuplicates(["order_id"]) deduplicates within each micro-batch only,
not globally across the full stream history.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, to_date


@dp.table(
    comment="Cleansed and validated orders, excluding cancelled records.",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_quantity", "quantity > 0")
@dp.expect_or_drop("valid_unit_price", "unit_price > 0")
@dp.expect_or_drop("valid_status", "status IS NOT NULL")
def orders_silver():
    return (
        spark.readStream.table("orders_bronze")
        .dropDuplicates(["order_id"])
        .filter(col("status").isNull() | (col("status") != "cancelled"))
        .withColumn("quantity", col("quantity").cast("int"))
        .withColumn("unit_price", col("unit_price").cast("double"))
        .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))
        .withColumn("revenue", col("quantity") * col("unit_price"))
        .select(
            "order_id",
            "customer_id",
            "product_id",
            "product_name",
            "quantity",
            "unit_price",
            "revenue",
            "order_date",
            "status",
            "_ingested_at",
        )
    )
