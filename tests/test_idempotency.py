"""Re-running a month must replace that month, never duplicate it or touch other months."""
from pyspark.sql import functions as F

from pipeline import bronze, config, extract, silver


def test_rerun_month_is_idempotent(spark, tmp_path, monkeypatch):
    for mod in (config, extract, bronze, silver):
        for name in ("LANDING", "BRONZE", "SILVER", "REJECTS"):
            if hasattr(mod, name):
                monkeypatch.setattr(mod, name, tmp_path / name.lower())

    for m in ("2013-01", "2013-02"):
        extract.extract_month(m)
        bronze.bronze_month(spark, m)
        silver.silver_month(spark, m)
    before = spark.read.parquet(str(tmp_path / "silver" / "flights")).groupBy("load_month").count().collect()

    extract.extract_month("2013-01")
    bronze.bronze_month(spark, "2013-01")
    silver.silver_month(spark, "2013-01")
    after = spark.read.parquet(str(tmp_path / "silver" / "flights")).groupBy("load_month").count().collect()

    assert sorted(before) == sorted(after)
    assert {r["load_month"]: r["count"] for r in after} == {"2013-01": 27004, "2013-02": 24951}
