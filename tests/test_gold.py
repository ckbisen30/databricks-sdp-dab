"""Tests for gold layer aggregation logic.

Since daily_revenue_gold() and product_revenue_gold() rely on
@dp.materialized_view and a spark global injected by SDP, these tests
replicate the aggregation logic on static DataFrames representing valid
silver output, via Databricks Connect.
"""
from datetime import date, datetime

import pytest
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count
from pyspark.sql.functions import sum as _sum
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ── Schema ────────────────────────────────────────────────────────────────────

_SILVER_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("revenue", DoubleType(), True),
    StructField("order_date", DateType(), True),
    StructField("status", StringType(), True),
    StructField("_ingested_at", TimestampType(), True),
])

_NOW = datetime(2024, 1, 1)

# ── Helpers ───────────────────────────────────────────────────────────────────


def _row(order_id, product_id, product_name, quantity, unit_price, revenue, order_date):
    return (order_id, "C001", product_id, product_name,
            quantity, unit_price, revenue, order_date, "completed", _NOW)


def _apply_daily_revenue(df: DataFrame) -> DataFrame:
    """Replicates daily_revenue_gold() on a static DataFrame."""
    return (
        df.groupBy("order_date")
        .agg(
            _sum("revenue").alias("total_revenue"),
            count("order_id").alias("order_count"),
        )
    )


def _apply_product_revenue(df: DataFrame) -> DataFrame:
    """Replicates product_revenue_gold() on a static DataFrame."""
    return (
        df.groupBy("product_id", "product_name")
        .agg(
            _sum("revenue").alias("total_revenue"),
            _sum("quantity").alias("total_units_sold"),
            count("order_id").alias("order_count"),
        )
    )


# ── Fixture ───────────────────────────────────────────────────────────────────


@pytest.fixture()
def silver_df(spark):
    rows = [
        _row("O001", "P001", "Widget A", 2, 10.0, 20.0, date(2024, 1, 1)),
        _row("O002", "P002", "Widget B", 3, 20.0, 60.0, date(2024, 1, 1)),
        _row("O003", "P001", "Widget A", 1, 10.0, 10.0, date(2024, 1, 2)),
    ]
    return spark.createDataFrame(rows, _SILVER_SCHEMA)


# ── daily_revenue_gold tests ──────────────────────────────────────────────────


def test_daily_revenue_totals(spark, silver_df):
    result = {r["order_date"]: r["total_revenue"]
              for r in _apply_daily_revenue(silver_df).collect()}
    assert result[date(2024, 1, 1)] == 80.0   # 20 + 60
    assert result[date(2024, 1, 2)] == 10.0


def test_daily_order_count(spark, silver_df):
    result = {r["order_date"]: r["order_count"]
              for r in _apply_daily_revenue(silver_df).collect()}
    assert result[date(2024, 1, 1)] == 2
    assert result[date(2024, 1, 2)] == 1


def test_daily_revenue_row_count(spark, silver_df):
    result = _apply_daily_revenue(silver_df)
    assert result.count() == 2   # one row per distinct date


def test_daily_revenue_empty_input(spark):
    df = spark.createDataFrame([], _SILVER_SCHEMA)
    assert _apply_daily_revenue(df).count() == 0


# ── product_revenue_gold tests ────────────────────────────────────────────────


def test_product_revenue_totals(spark, silver_df):
    result = {r["product_id"]: r["total_revenue"]
              for r in _apply_product_revenue(silver_df).collect()}
    assert result["P001"] == 30.0   # 20 + 10
    assert result["P002"] == 60.0


def test_product_units_sold(spark, silver_df):
    result = {r["product_id"]: r["total_units_sold"]
              for r in _apply_product_revenue(silver_df).collect()}
    assert result["P001"] == 3   # 2 + 1
    assert result["P002"] == 3


def test_product_order_count(spark, silver_df):
    result = {r["product_id"]: r["order_count"]
              for r in _apply_product_revenue(silver_df).collect()}
    assert result["P001"] == 2
    assert result["P002"] == 1


def test_product_revenue_row_count(spark, silver_df):
    result = _apply_product_revenue(silver_df)
    assert result.count() == 2   # one row per distinct product


def test_product_revenue_empty_input(spark):
    df = spark.createDataFrame([], _SILVER_SCHEMA)
    assert _apply_product_revenue(df).count() == 0
