with bounds as (
    select min(flight_date) as d0, max(flight_date) as d1 from {{ ref('stg_flights') }}
)
select
    cast(d as date) as date_key,
    extract(year from d) as year,
    extract(month from d) as month,
    extract(day from d) as day,
    extract(isodow from d) as iso_day_of_week,
    strftime(d, '%A') as day_name,
    extract(isodow from d) in (6, 7) as is_weekend,
    extract(quarter from d) as quarter
from bounds, generate_series(d0, d1, interval 1 day) as t(d)
