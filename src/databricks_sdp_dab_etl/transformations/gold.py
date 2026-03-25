"""
Gold layer — aggregated sales metrics for reporting.

Produces two materialised tables:
  - daily_revenue_gold   : revenue and order count per day
  - product_revenue_gold : lifetime revenue and units sold per product
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, sum as _sum


@dp.materialized_view(
    comment="Daily total revenue and order count. Fully recomputed on each pipeline run.",
    table_properties={"quality": "gold"},
)
def daily_revenue_gold():
    return (
        spark.read.table("orders_silver")
        .groupBy("order_date")
        .agg(
            _sum("revenue").alias("total_revenue"),
            count("order_id").alias("order_count"),
        )
    )


@dp.materialized_view(
    comment="Lifetime revenue and units sold per product.",
    table_properties={"quality": "gold"},
)
def product_revenue_gold():
    return (
        spark.read.table("orders_silver")
        .groupBy("product_id", "product_name")
        .agg(
            _sum("revenue").alias("total_revenue"),
            _sum("quantity").alias("total_units_sold"),
            count("order_id").alias("order_count"),
        )
    )
