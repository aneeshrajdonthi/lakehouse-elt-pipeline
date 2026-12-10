-- Silver flights, read straight from the lake's Parquet files.
select
    flight_id,
    load_month,
    flight_date,
    year, month, day,
    carrier,
    flight as flight_number,
    coalesce(tailnum, 'UNKNOWN') as tailnum,
    origin,
    dest,
    sched_dep_time,
    dep_time,
    dep_delay,
    sched_arr_time,
    arr_time,
    arr_delay,
    air_time,
    distance,
    hour as sched_dep_hour,
    sched_dep_ts,
    is_cancelled,
    is_diverted
from read_parquet('{{ var("lake_root") }}/silver/flights/*/*.parquet', hive_partitioning = true)
