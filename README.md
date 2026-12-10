# Lakehouse ELT Pipeline: NYC Flights 2013

A batch ELT pipeline that loads every flight that left New York's three airports in 2013
(336,776 flights, plus hourly weather, aircraft, airports and airlines) through a
**bronze → silver → gold** medallion lake into a **star schema** that analysts can query.

- **PySpark** lands and cleans the raw files (bronze, silver)
- **dbt + DuckDB** builds the warehouse: dimensions, an incremental fact table and a reporting mart
- **Apache Airflow** runs it month by month, with retries and backfill
- **39 dbt data tests + 7 pytest unit tests** guard every layer; **GitHub Actions** runs them on every push

```mermaid
flowchart LR
    S["Source exports<br/>(monthly CSV drops)"] --> L["Landing<br/>CSV"]
    L -->|PySpark| B["Bronze<br/>Parquet, raw strings,<br/>+ ingestion metadata"]
    B -->|PySpark| SV["Silver<br/>typed, de-duplicated,<br/>validated"]
    B -.->|rule failures| R["Rejects<br/>row + reason"]
    SV -->|dbt| G["Gold (DuckDB)<br/>star schema + mart"]
    G --> T["dbt tests<br/>39 checks"]
    A(["Airflow DAG<br/>@monthly, catchup"]) -.orchestrates.-> L & B & SV & G & T
```

## The data

[nycflights13](https://github.com/hadley/nycflights13) is a real public dataset from the US
Bureau of Transportation Statistics. The pipeline treats it like an upstream system:
`pipeline/extract.py` drops flights into the landing zone **one CSV per month**, and the
reference tables (weather, planes, airports, airlines) as full snapshots.

## Layers

| Layer | Tech | What happens |
|---|---|---|
| Landing | pandas | One CSV per month, overwritten on re-run so a month is never dropped twice |
| Bronze | PySpark → Parquet | Raw values kept as strings so a bad upstream type never fails ingestion; adds `_source_file` and `_ingested_at`; partitioned by `load_month` |
| Silver | PySpark → Parquet | Casts types; de-duplicates on the natural key (date, carrier, flight no., origin, scheduled departure) keeping the latest ingestion; flags cancelled and diverted flights; sends rule-breaking rows to `rejects/` with a reason; builds a stable SHA-256 `flight_id` |
| Gold | dbt + DuckDB | `dim_date`, `dim_carrier`, `dim_airport`, `dim_plane`, incremental `fct_flights` (with origin weather at the scheduled hour), and `mart_carrier_monthly_performance` |

### Star schema

```mermaid
erDiagram
    fct_flights }o--|| dim_date : date_key
    fct_flights }o--|| dim_carrier : carrier_key
    fct_flights }o--|| dim_airport : origin_airport_key
    fct_flights }o--|| dim_airport : dest_airport_key
    fct_flights }o--|| dim_plane : plane_key
    fct_flights {
        string flight_id PK
        date date_key FK
        double dep_delay
        double arr_delay
        bool is_cancelled
        bool is_on_time_arrival
        double origin_temp_f
        double origin_visibility_mi
    }
```

## What the pipeline found in the data

These are measured from a full 2013 run, not estimates:

| Check | Result |
|---|---|
| Flights loaded into `fct_flights` | **336,776**, reconciled month by month against silver |
| Cancelled flights (no departure time) | **8,255**, kept and flagged rather than dropped |
| Flights whose tail number is missing or not in the aircraft registry | **52,606**, mapped to an `UNKNOWN` plane member so no fact row is lost |
| Destination codes missing from the airport reference list | **4**, added to `dim_airport` as unknown members so joins stay complete |
| Repeated hourly weather readings in the source | **3**, de-duplicated in silver |
| Flights with no matching weather reading for their origin hour | 1,573 (weather columns left null) |
| Silver hard-rule rejects | 0 for this dataset; the reject path is covered by unit tests |

## Data quality

**dbt (39 tests)**: uniqueness and not-null on every key, foreign-key `relationships`
from the fact table to all four dimensions, accepted values for origin airports,
range checks (distance, air time, departure delay, on-time %), plus two custom tests:

- `assert_fact_reconciles_with_silver`: fact row count equals silver row count for every month
- `assert_cancelled_flights_have_no_air_time`: a business rule check

Two generic tests (`accepted_range`, `unique_combination`) are written as macros in
`dbt/macros/` instead of pulling in a package.

**pytest (7 tests)**: type casting, de-duplication keeps the latest ingestion,
cancelled vs diverted flags, every reject rule, stable `flight_id`, and an
**idempotency test** that re-runs January and checks no month gains or loses rows.

## Idempotency and backfills

- Spark writes with `partitionOverwriteMode=dynamic`, so re-running a month replaces only that month's partition.
- `fct_flights` is incremental with `unique_key=flight_id` and `delete+insert`; the DAG passes `load_month` so a run touches one month.
- The Airflow DAG is `@monthly` with `catchup=True` and `max_active_runs=1`: switching it on backfills January to December in order, and any month can be cleared and re-run safely.

## Run it

Needs Python 3.11+ and Java 17 (for Spark).

```bash
pip install -r requirements.txt
make backfill        # landing -> bronze -> silver for all 12 months (about 1 minute)
make dbt             # build the warehouse and run the 39 dbt tests
make test            # pytest
make month M=2013-07 # re-load a single month end to end
```

Query the result:

```bash
python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb').sql('select * from mart_carrier_monthly_performance order by on_time_arrival_pct desc limit 5'))"
```

### With Airflow

```bash
docker compose up --build      # Airflow 3 standalone on http://localhost:8080
```

Turn on `flights_lakehouse_monthly` and it backfills 2013. The DAG was tested end to end with
`airflow dags test flights_lakehouse_monthly 2013-03-01` on Airflow 3.1.8 (all six tasks succeeded).

## Project layout

```
pipeline/       extract.py, bronze.py, silver.py, run.py (local backfill), spark.py, config.py
dbt/            models/staging, models/marts, macros (generic tests), tests (singular tests)
dags/           flights_lakehouse_dag.py
tests/          pytest unit and idempotency tests
.github/        CI: unit tests -> two-month backfill -> dbt build
```

## What I'd change for production

- Swap local Parquet + DuckDB for object storage (S3/ADLS) + Snowflake, Databricks or BigQuery; the dbt models carry over with an adapter change.
- Add Delta Lake or Iceberg tables for ACID writes and time travel in bronze/silver.
- Run Airflow with Postgres and the Celery or Kubernetes executor, and alert on failed dbt tests.
- Add freshness checks on sources and row-count anomaly alerts per month.
