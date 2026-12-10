select faa as airport_code, name as airport_name, lat, lon, alt, tzone
from read_parquet('{{ var("lake_root") }}/silver/airports/*.parquet')
