from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from weather_elt import pipeline

DATA = Path(__file__).resolve().parents[1] / "data"
RAW = str(DATA / "raw")
DB = str(DATA / "weather.duckdb")
# The archive API publishes with a delay of several days.
LAG_DAYS = 7


@dag(
    schedule=CronDataIntervalTimetable("0 6 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,  # DuckDB allows a single writer
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
)
def weather_elt():
    @task
    def extract(data_interval_start=None):
        day = (data_interval_start - timedelta(days=LAG_DAYS)).strftime("%Y-%m-%d")
        pipeline.extract(day, RAW)
        return day

    @task
    def load(day):
        pipeline.load(day, RAW, DB)
        return day

    @task
    def transform(day):
        pipeline.transform(DB)
        return day

    @task
    def quality_check(day):
        pipeline.check_quality(day, DB)

    quality_check(transform(load(extract())))


weather_elt()
