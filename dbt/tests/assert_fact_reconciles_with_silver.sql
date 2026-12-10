-- Reconciliation: every month must have exactly as many fact rows as silver rows.
-- Returns the months that disagree; zero rows means the load is complete.
with silver as (
    select load_month, count(*) as n from {{ ref('stg_flights') }} group by 1
),
fact as (
    select load_month, count(*) as n from {{ ref('fct_flights') }} group by 1
)
select s.load_month, s.n as silver_rows, coalesce(f.n, 0) as fact_rows
from silver s
left join fact f using (load_month)
where s.n <> coalesce(f.n, 0)
