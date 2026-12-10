{{ config(
    materialized = 'incremental',
    unique_key = 'flight_id',
    incremental_strategy = 'delete+insert'
) }}

-- One row per scheduled flight, with the weather at the origin in the scheduled departure hour.
with flights as (
    select * from {{ ref('stg_flights') }}
    {% if is_incremental() and var('load_month') %}
      where load_month = '{{ var("load_month") }}'
    {% endif %}
),
weather as (
    select * from {{ ref('stg_weather') }}
),
planes as (
    select plane_key from {{ ref('dim_plane') }}
)
select
    f.flight_id,
    f.load_month,
    f.flight_date as date_key,
    f.carrier as carrier_key,
    f.origin as origin_airport_key,
    f.dest as dest_airport_key,
    coalesce(p.plane_key, 'UNKNOWN') as plane_key,
    f.flight_number,
    f.sched_dep_ts,
    f.dep_delay,
    f.arr_delay,
    f.air_time,
    f.distance,
    f.is_cancelled,
    f.is_diverted,
    coalesce(f.arr_delay <= 15, false) and not f.is_cancelled as is_on_time_arrival,
    w.temp as origin_temp_f,
    w.wind_speed as origin_wind_mph,
    w.precip as origin_precip_in,
    w.visib as origin_visibility_mi
from flights f
left join planes p on p.plane_key = f.tailnum
left join weather w
  on w.origin = f.origin and w.year = f.year and w.month = f.month
 and w.day = f.day and w.hour = f.sched_dep_hour
