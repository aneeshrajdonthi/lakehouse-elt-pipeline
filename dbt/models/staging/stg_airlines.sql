select carrier, name as carrier_name
from read_parquet('{{ var("lake_root") }}/silver/airlines/*.parquet')
