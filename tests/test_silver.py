"""Tests for silver layer transformation logic.

Since orders_silver() relies on @dp.table and a spark global injected by the
SDP framework, these tests replicate the body logic and @dp.expect_or_drop
rules on static DataFrames via Databricks Connect.
"""
from datetime import date, datetime

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_date
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

# ── Schema ────────────────────────────────────────────────────────────────────

_BRONZE_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("unit_price", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("status", StringType(), True),
    StructField("_ingested_at", TimestampType(), True),
])

_NOW = datetime(2024, 1, 1)

# ── Helpers ───────────────────────────────────────────────────────────────────


def _row(
    order_id="O001",
    customer_id="C001",
    product_id="P001",
    product_name="Widget A",
    quantity="2",
    unit_price="10.00",
    order_date="2024-01-01",
    status="completed",
):
    return (order_id, customer_id, product_id, product_name,
            quantity, unit_price, order_date, status, _NOW)


def _apply_silver(df: DataFrame) -> DataFrame:
    """Replicates orders_silver() body + @dp.expect_or_drop rules on a static DataFrame."""
    transformed = (
        df
        .dropDuplicates(["order_id"])
        .filter(col("status").isNull() | (col("status") != "cancelled"))
        .withColumn("quantity", col("quantity").cast("int"))
        .withColumn("unit_price", col("unit_price").cast("double"))
        .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))
        .withColumn("revenue", col("quantity") * col("unit_price"))
        .select(
            "order_id", "customer_id", "product_id", "product_name",
            "quantity", "unit_price", "revenue", "order_date", "status", "_ingested_at",
        )
    )
    # Simulate @dp.expect_or_drop (applied by the DLT framework after function returns)
    return (
        transformed
        .filter(col("order_id").isNotNull())
        .filter(col("quantity") > 0)
        .filter(col("unit_price") > 0)
        .filter(col("status").isNotNull())
    )


# ── Tests ─────────────────────────────────────────────────────────────────────


def test_cancelled_orders_excluded(spark):
    df = spark.createDataFrame([
        _row(order_id="O001", status="completed"),
        _row(order_id="O002", status="cancelled"),
    ], _BRONZE_SCHEMA)
    result = _apply_silver(df)
    assert result.count() == 1
    assert result.first()["order_id"] == "O001"


def test_null_order_id_dropped(spark):
    df = spark.createDataFrame([_row(order_id=None)], _BRONZE_SCHEMA)
    assert _apply_silver(df).count() == 0


def test_zero_quantity_dropped(spark):
    df = spark.createDataFrame([_row(quantity="0")], _BRONZE_SCHEMA)
    assert _apply_silver(df).count() == 0


def test_negative_quantity_dropped(spark):
    df = spark.createDataFrame([_row(quantity="-1")], _BRONZE_SCHEMA)
    assert _apply_silver(df).count() == 0


def test_negative_unit_price_dropped(spark):
    df = spark.createDataFrame([_row(unit_price="-5.00")], _BRONZE_SCHEMA)
    assert _apply_silver(df).count() == 0


def test_null_status_dropped(spark):
    df = spark.createDataFrame([_row(status=None)], _BRONZE_SCHEMA)
    assert _apply_silver(df).count() == 0


def test_revenue_computed(spark):
    df = spark.createDataFrame([_row(quantity="3", unit_price="20.00")], _BRONZE_SCHEMA)
    assert _apply_silver(df).first()["revenue"] == 60.0


def test_quantity_cast_to_int(spark):
    df = spark.createDataFrame([_row(quantity="5")], _BRONZE_SCHEMA)
    result = _apply_silver(df)
    assert result.schema["quantity"].dataType.simpleString() == "int"
    assert result.first()["quantity"] == 5


def test_unit_price_cast_to_double(spark):
    df = spark.createDataFrame([_row(unit_price="12.50")], _BRONZE_SCHEMA)
    result = _apply_silver(df)
    assert result.schema["unit_price"].dataType.simpleString() == "double"
    assert result.first()["unit_price"] == 12.5


def test_order_date_parsed(spark):
    df = spark.createDataFrame([_row(order_date="2024-03-15")], _BRONZE_SCHEMA)
    assert _apply_silver(df).first()["order_date"] == date(2024, 3, 15)


def test_duplicate_order_id_deduped(spark):
    df = spark.createDataFrame([
        _row(order_id="O001", customer_id="C001"),
        _row(order_id="O001", customer_id="C002"),
    ], _BRONZE_SCHEMA)
    assert _apply_silver(df).count() == 1


def test_output_columns(spark):
    df = spark.createDataFrame([_row()], _BRONZE_SCHEMA)
    result = _apply_silver(df)
    expected = {
        "order_id", "customer_id", "product_id", "product_name",
        "quantity", "unit_price", "revenue", "order_date", "status", "_ingested_at",
    }
    assert set(result.columns) == expected
