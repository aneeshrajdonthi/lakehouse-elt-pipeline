"""Run extract -> bronze -> silver for one or more months in a single Spark session.

Used for local backfills and CI. The Airflow DAG runs the same functions one month per task.

Usage:
    python -m pipeline.run --months 2013-01 2013-02
    python -m pipeline.run --year 2013          # all twelve months
"""
import argparse
import json
import time

from pipeline import bronze, extract, silver
from pipeline.spark import get_spark


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--months", nargs="*", default=[])
    p.add_argument("--year", type=int)
    p.add_argument("--skip-reference", action="store_true")
    a = p.parse_args()
    months = list(a.months) + ([f"{a.year}-{m:02d}" for m in range(1, 13)] if a.year else [])

    spark = get_spark("lakehouse-run")
    report = {}
    if not a.skip_reference:
        extract.extract_reference()
        bronze.bronze_reference(spark)
        report["reference"] = silver.silver_reference(spark)
    for m in months:
        t0 = time.perf_counter()
        extract.extract_month(m)
        bronze.bronze_month(spark, m)
        report[m] = silver.silver_month(spark, m) | {"seconds": round(time.perf_counter() - t0, 1)}
        print(m, report[m], flush=True)
    spark.stop()
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
