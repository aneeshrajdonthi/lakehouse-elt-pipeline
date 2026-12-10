select carrier as carrier_key, carrier_name from {{ ref('stg_airlines') }}
