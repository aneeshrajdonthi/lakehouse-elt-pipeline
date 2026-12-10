select tailnum as plane_key, year_built, aircraft_type, manufacturer, model, engines, seats, engine
from {{ ref('stg_planes') }}
union all
-- One unknown member for flights whose tail number is missing or not in the plane registry.
select 'UNKNOWN', null, 'Unknown', null, null, null, null, null
