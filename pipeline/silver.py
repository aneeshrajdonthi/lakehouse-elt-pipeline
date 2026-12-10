"""Stage 2 (silver): type, validate, de-duplicate.

Flights rules
  * cast every column to its real type (source CSVs carry floats like "517.0" for ints)
  * de-duplicate on the natural key (date, carrier, flight number, origin, scheduled
    departure), keeping the most recently ingested copy
  * a flight with no actual departure time is kept and flagged is_cancelled
  * a row that breaks a hard rule goes to data/rejects/ with the rule it broke

Usage:
    python -m pipeline.silver --month 2013-01
    python -m pipeline.silver --reference
"""
import argparse

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pipeline.config import BRONZE, REJECTS, SILVER
from pipeline.spark import get_spark

NATURAL_KEY = ["year", "month", "day", "carrier", "flight", "origin", "sched_dep_time"]

INT_COLS = ["year", "month", "day", "dep_time", "sched_dep_time", "arr_time",
            "sched_arr_time", "flight", "hour", "minute"]
DOUBLE_COLS = ["dep_delay", "arr_delay", "air_time", "distance"]


def _to_int(c):
    return F.col(c).cast("double").cast("int")


def type_flights(df: DataFrame) -> DataFrame:
    for c in INT_COLS:
        df = df.withColumn(c, _to_int(c))
    for c in DOUBLE_COLS:
        df = df.withColumn(c, F.col(c).cast("double"))
    for c in ["carrier", "tailnum", "origin", "dest"]:
        df = df.withColumn(c, F.nullif(F.trim(F.col(c)), F.lit("")))
    return df


def _valid_hhmm(c):
    return F.col(c).between(0, 2400) & ((F.col(c) % 100) < 60)


def reject_reason(df: DataFrame) -> DataFrame:
    """First broken rule per row, or null when the row is clean."""
    return df.withColumn(
        "reject_reason",
        F.when(F.col("carrier").isNull() | F.col("origin").isNull() | F.col("dest").isNull()
               | F.col("flight").isNull(), "missing_key_field")
        .when(F.col("origin") == F.col("dest"), "origin_equals_dest")
        .when(~_valid_hhmm("sched_dep_time") | ~_valid_hhmm("sched_arr_time"), "invalid_schedule_time")
        .when(F.col("distance").isNull() | (F.col("distance") <= 0), "non_positive_distance")
        .when(F.col("air_time").isNotNull() & (F.col("air_time") <= 0), "non_positive_air_time"),
    )


def dedupe(df: DataFrame) -> DataFrame:
    w = Window.partitionBy(*NATURAL_KEY).orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def enrich(df: DataFrame) -> DataFrame:
    # Schedule times are local airport times with no zone, so keep them zone-naive.
    sched_dep = F.make_timestamp_ntz(
        "year", "month", "day",
        (F.col("sched_dep_time") / 100).cast("int"), F.col("sched_dep_time") % 100, F.lit(0))
    return (
        df.withColumn("flight_id", F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in NATURAL_KEY]), 256))
        .withColumn("flight_date", F.make_date("year", "month", "day"))
        .withColumn("sched_dep_ts", sched_dep)
        .withColumn("is_cancelled", F.col("dep_time").isNull())
        .withColumn("is_diverted", F.col("dep_time").isNotNull() & F.col("arr_delay").isNull())
    )


def transform_flights(bronze: DataFrame):
    typed = type_flights(bronze)
    checked = reject_reason(typed)
    rejects = checked.filter("reject_reason is not null")
    clean = enrich(dedupe(checked.filter("reject_reason is null").drop("reject_reason")))
    return clean.drop("_source_file"), rejects


def silver_month(spark, month: str) -> dict:
    bronze = spark.read.parquet(str(BRONZE / "flights")).filter(F.col("load_month") == month)
    clean, rejects = transform_flights(bronze)
    clean.write.mode("overwrite").partitionBy("load_month").parquet(str(SILVER / "flights"))
    rejects.write.mode("overwrite").partitionBy("load_month").parquet(str(REJECTS / "flights"))
    return {"in": bronze.count(), "clean": clean.count(), "rejected": rejects.count()}


def silver_reference(spark) -> dict:
    out = {}
    airlines = spark.read.parquet(str(BRONZE / "airlines")).select("carrier", "name").dropDuplicates(["carrier"])
    airports = (spark.read.parquet(str(BRONZE / "airports"))
                .select("faa", "name", F.col("lat").cast("double"), F.col("lon").cast("double"),
                        F.col("alt").cast("int"), "tzone")
                .dropDuplicates(["faa"]))
    planes = (spark.read.parquet(str(BRONZE / "planes"))
              .select("tailnum", F.col("year").cast("double").cast("int").alias("year_built"), "type",
                      "manufacturer", "model", F.col("engines").cast("int"), F.col("seats").cast("int"), "engine")
              .dropDuplicates(["tailnum"]))
    w = spark.read.parquet(str(BRONZE / "weather"))
    for c in ["year", "month", "day", "hour"]:
        w = w.withColumn(c, F.col(c).cast("double").cast("int"))
    for c in ["temp", "dewp", "humid", "wind_dir", "wind_speed", "wind_gust", "precip", "pressure", "visib"]:
        w = w.withColumn(c, F.col(c).cast("double"))
    # The source has a few repeated (origin, hour) readings; keep one.
    weather = w.drop("time_hour", "_source_file", "_ingested_at").dropDuplicates(["origin", "year", "month", "day", "hour"])
    for name, df in {"airlines": airlines, "airports": airports, "planes": planes, "weather": weather}.items():
        df.write.mode("overwrite").parquet(str(SILVER / name))
        out[name] = df.count()
    out["weather_duplicates_dropped"] = w.count() - out["weather"]
    return out


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--month")
    p.add_argument("--reference", action="store_true")
    a = p.parse_args()
    spark = get_spark("silver")
    if a.reference:
        print(silver_reference(spark))
    if a.month:
        print(f"silver flights {a.month}: {silver_month(spark, a.month)}")
    spark.stop()
