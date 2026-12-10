-- Analyst-facing mart: on-time performance by carrier and month.
select
    d.year,
    d.month,
    c.carrier_key,
    c.carrier_name,
    count(*) as scheduled_flights,
    sum(case when f.is_cancelled then 1 else 0 end) as cancelled_flights,
    round(avg(case when f.is_cancelled then 0 else 1 end) * 100, 2) as completion_rate_pct,
    round(avg(case when f.is_on_time_arrival then 1.0 else 0 end) * 100, 2) as on_time_arrival_pct,
    round(avg(f.dep_delay), 2) as avg_dep_delay_min,
    round(quantile_cont(f.arr_delay, 0.9), 1) as p90_arr_delay_min
from {{ ref('fct_flights') }} f
join {{ ref('dim_date') }} d on d.date_key = f.date_key
join {{ ref('dim_carrier') }} c on c.carrier_key = f.carrier_key
group by all
