select tailnum, year_built, type as aircraft_type, manufacturer, model, engines, seats, engine
from read_parquet('{{ var("lake_root") }}/silver/planes/*.parquet')
