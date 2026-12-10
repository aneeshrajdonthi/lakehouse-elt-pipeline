-- Every airport in the reference list, plus any code that appears in flights but not
-- in the list (the source has a few), so no fact row loses its airport.
with ref_airports as (
    select airport_code, airport_name, lat, lon, alt, tzone from {{ ref('stg_airports') }}
),
flight_codes as (
    select origin as airport_code from {{ ref('stg_flights') }}
    union
    select dest from {{ ref('stg_flights') }}
)
select airport_code as airport_key, airport_name, lat, lon, alt, tzone, true as in_reference_list
from ref_airports
union all
select f.airport_code, 'Unknown (' || f.airport_code || ')', null, null, null, null, false
from flight_codes f
left join ref_airports r using (airport_code)
where r.airport_code is null
