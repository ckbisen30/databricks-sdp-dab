"""
Bronze layer — Auto Loader ingestion from ADLS Gen2 landing zone.

Reads CSV files incrementally using cloudFiles (Auto Loader) and appends
metadata columns for traceability.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp


@dp.table(
    comment="Raw orders ingested from ADLS Gen2 landing zone via Auto Loader. "
            "No transformations applied — source data preserved as-is.",
    table_properties={"quality": "bronze"},
)
def orders_bronze():
    landing_path = spark.conf.get("landing_zone_path")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .load(landing_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", col("_metadata.file_path"))
    )
