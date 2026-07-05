.RECIPEPREFIX = >
.PHONY: help setup build build-sample test lint serve dashboard clean
PY ?= python3
export PYTHONPATH := src

help:
> @echo "make setup         install runtime + dev dependencies"
> @echo "make build         run the full pipeline (all months, full volume)"
> @echo "make build-sample  fast run (250k rows/month) for local/CI"
> @echo "make test          run the unit test suite"
> @echo "make lint          ruff lint src + tests"
> @echo "make serve         print headline analytics from the warehouse"
> @echo "make dashboard     launch the Streamlit dashboard"
> @echo "make clean         remove the lakehouse + warehouse (keeps raw files)"

setup:
> $(PY) -m pip install -r requirements.txt -r requirements-dev.txt

build:
> $(PY) -m nyc_lakehouse.pipeline

build-sample:
> NYC_SAMPLE_ROWS=250000 $(PY) -m nyc_lakehouse.pipeline

test:
> $(PY) -m pytest

lint:
> $(PY) -m ruff check src tests

serve:
> $(PY) -m nyc_lakehouse.serving.duckdb_serve

dashboard:
> $(PY) -m streamlit run dashboard/app.py

clean:
> rm -rf data/lakehouse data/warehouse.duckdb spark-warehouse metastore_db derby.log
