# CitiBike ETL (Databricks Asset Bundle)

## Overview

This repository defines a Databricks Asset Bundle (DAB) for a CitiBike ETL pipeline with
Bronze → Silver → Gold layers. The same pipeline is provided as:

- Python wheel tasks (`citibike_etl/scripts/`)
- Notebook tasks (`citibike_etl/notebooks/`)
- A Delta Live Tables pipeline (`citibike_etl/dlt/`)
- A generic DLT change-data pattern (`citibike_etl/dlt/pattern/`)

## Project layout

- `citibike_etl/`: ETL logic (scripts, notebooks, and DLT)
- `resources/`: jobs, pipelines, and cluster definitions
- `src/`: shared Python utilities used by jobs and notebooks
- `tests/`: unit tests for shared Python code
- `fixtures/`: local data fixtures (mainly for tests)

## Data flow

- Input CSV: `/Volumes/${catalog}/00_landing/source_citibike_data/JC-202503-citibike-tripdata.csv`
- Bronze table: `${catalog}.01_bronze.jc_citibike`
- Silver table: `${catalog}.02_silver.jc_citibike`
  - Adds `trip_duration_mins` and `trip_start_date`
- Gold tables:
  - `${catalog}.03_gold.daily_ride_summary`
  - `${catalog}.03_gold.daily_station_performance`

## Quickstart

Prerequisites:
- Databricks CLI configured (`databricks configure`)
- `uv` installed for local dependency management

Install dependencies:
```
uv sync --dev
```

Validate and deploy the bundle:
```
databricks bundle validate
databricks bundle deploy --target dev
```

Run a job or pipeline:
```
databricks bundle run --target dev citibike_etl_pipeline_py
databricks bundle run --target dev citibike_etl_nb
databricks bundle run --target dev pipeline_citibike_etl_pipeline
```

Run tests:
```
uv run pytest
```

## Configuration

- Bundle targets and variables live in `databricks.yml`.
- `catalog` defaults to `citibike_dev`; override per target in `databricks.yml`.
- Cluster defaults are defined in `resources/clusters.yml`.

## Reusable snippets

Shared helper functions are in:

- `src/citibike/citibike_utils.py` (`get_trip_duration_mins`)
- `src/utils/datetime_utils.py` (`timestamp_to_date_col`)
