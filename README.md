# Weather ELT with Airflow and DuckDB

A daily pipeline that loads weather for Delhi, Mumbai and Bengaluru from the
[Open-Meteo](https://open-meteo.com/) archive API.

```
extract (raw JSON) -> load (upsert to staging) -> transform (SQL mart) -> quality check
```

## What it does
- Airflow DAG with catchup backfill and task retries, plus HTTP retry with backoff
- Idempotent load: primary key on city and date
- SQL window functions for 7-day rolling metrics
- A run fails on missing or impossible values
- pytest tests that need no network, run by GitHub Actions

## Run without Airflow
```bash
pip install duckdb requests
python run_local.py 2026-12-01 2026-12-02
```

## Run with Airflow (Python 3.12, Linux, macOS or WSL)
```bash
pip install -r requirements.txt -c https://raw.githubusercontent.com/apache/airflow/constraints-3.1.0/constraints-3.12.txt
export AIRFLOW_HOME=$PWD/.airflow PYTHONPATH=$PWD
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

## Limits
DuckDB allows one writer, so only one DAG run is active at a time.
