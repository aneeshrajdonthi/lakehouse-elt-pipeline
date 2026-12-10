export LAKE_ROOT ?= $(CURDIR)/data

.PHONY: install backfill month dbt test all clean

install:
	pip install -r requirements.txt

backfill:            ## landing -> bronze -> silver for all of 2013
	python -m pipeline.run --year 2013

month:               ## one month, e.g. make month M=2013-07
	python -m pipeline.run --months $(M) --skip-reference
	cd dbt && dbt build --profiles-dir . --select fct_flights+ --vars '{load_month: "$(M)"}'

dbt:                 ## build and test the gold layer
	cd dbt && dbt build --profiles-dir .

test:
	python -m pytest -q tests

all: backfill dbt test

clean:
	rm -rf data dbt/target dbt/logs
