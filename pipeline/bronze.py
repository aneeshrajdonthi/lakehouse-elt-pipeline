"""Stage 1 (bronze): land raw CSV as Parquet, unchanged except for ingestion metadata.

Every column stays a string here on purpose: bronze is a faithful copy of what the
source sent, so a bad upstream type never fails ingestion and can be replayed later.

Usage:
    python -m pipeline.bronze --month 2013-01
    python -m pipeline.bronze --reference
"""
import argparse

from pyspark.sql import functions as F

from pipeline.config import BRONZE, LANDING, REFERENCE_TABLES
from pipeline.spark import get_spark


def _read_raw(spark, path):
    return (
        spark.read.option("header", True).option("inferSchema", False).csv(str(path))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
    )


def bronze_month(spark, month: str) -> int:
    df = _read_raw(spark, LANDING / "flights" / f"month={month}").withColumn("load_month", F.lit(month))
    # Dynamic partition overwrite: idempotent per month.
    df.write.mode("overwrite").partitionBy("load_month").parquet(str(BRONZE / "flights"))
    return df.count()


def bronze_reference(spark) -> dict:
    counts = {}
    for name in REFERENCE_TABLES:
        df = _read_raw(spark, LANDING / name)
        df.write.mode("overwrite").parquet(str(BRONZE / name))
        counts[name] = df.count()
    return counts


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--month")
    p.add_argument("--reference", action="store_true")
    a = p.parse_args()
    spark = get_spark("bronze")
    if a.reference:
        print(bronze_reference(spark))
    if a.month:
        print(f"bronze flights {a.month}: {bronze_month(spark, a.month)} rows")
    spark.stop()
