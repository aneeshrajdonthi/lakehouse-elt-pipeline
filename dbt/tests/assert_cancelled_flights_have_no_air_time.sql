-- A cancelled flight never left the gate, so it cannot have an air time.
select flight_id from {{ ref('fct_flights') }}
where is_cancelled and air_time is not null
