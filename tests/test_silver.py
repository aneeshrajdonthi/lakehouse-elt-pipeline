"""Silver-layer rules, tested on small hand-built frames."""
from datetime import datetime

from pipeline.silver import transform_flights

COLS = ["year", "month", "day", "dep_time", "sched_dep_time", "dep_delay", "arr_time",
        "sched_arr_time", "arr_delay", "carrier", "flight", "tailnum", "origin", "dest",
        "air_time", "distance", "hour", "minute", "_source_file", "_ingested_at", "load_month"]

T1 = datetime(2024, 1, 1, 10, 0)
T2 = datetime(2024, 1, 2, 10, 0)


def row(**over):
    base = dict(year="2013", month="1", day="1", dep_time="517.0", sched_dep_time="515",
                dep_delay="2.0", arr_time="830.0", sched_arr_time="819", arr_delay="11.0",
                carrier="UA", flight="1545", tailnum="N14228", origin="EWR", dest="IAH",
                air_time="227.0", distance="1400.0", hour="5", minute="15",
                _source_file="f.csv", _ingested_at=T1, load_month="2013-01")
    base.update(over)
    return tuple(base[c] for c in COLS)


def run(spark, rows):
    df = spark.createDataFrame(rows, COLS)
    clean, rejects = transform_flights(df)
    return clean.collect(), rejects.collect()


def test_float_strings_are_cast_to_ints(spark):
    clean, _ = run(spark, [row()])
    assert clean[0]["dep_time"] == 517
    assert clean[0]["sched_dep_ts"] == datetime(2013, 1, 1, 5, 15)


def test_duplicates_keep_latest_ingestion(spark):
    clean, _ = run(spark, [row(arr_delay="11.0", _ingested_at=T1),
                           row(arr_delay="40.0", _ingested_at=T2)])
    assert len(clean) == 1
    assert clean[0]["arr_delay"] == 40.0


def test_missing_departure_is_cancelled_not_rejected(spark):
    clean, rejects = run(spark, [row(dep_time="", dep_delay="", arr_time="", arr_delay="", air_time="")])
    assert len(clean) == 1 and not rejects
    assert clean[0]["is_cancelled"] is True


def test_departed_without_arrival_delay_is_diverted(spark):
    clean, _ = run(spark, [row(arr_delay="", air_time="")])
    assert clean[0]["is_diverted"] is True


def test_hard_rule_violations_are_rejected_with_reason(spark):
    _, rejects = run(spark, [
        row(flight="1", carrier=""),
        row(flight="2", dest="EWR"),
        row(flight="3", sched_dep_time="2575"),
        row(flight="4", distance="0"),
        row(flight="5", air_time="-3.0"),
    ])
    reasons = sorted(r["reject_reason"] for r in rejects)
    assert reasons == sorted(["missing_key_field", "origin_equals_dest", "invalid_schedule_time",
                              "non_positive_distance", "non_positive_air_time"])


def test_flight_id_is_stable_across_runs(spark):
    a, _ = run(spark, [row()])
    b, _ = run(spark, [row(_ingested_at=T2)])
    assert a[0]["flight_id"] == b[0]["flight_id"]
