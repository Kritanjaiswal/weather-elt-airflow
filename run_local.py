"""Run the pipeline without Airflow: python run_local.py 2026-01-01 2026-01-02"""
import sys

from weather_elt import pipeline

for day in sys.argv[1:]:
    pipeline.extract(day, "data/raw")
    pipeline.load(day, "data/raw", "data/weather.duckdb")
    pipeline.transform("data/weather.duckdb")
    pipeline.check_quality(day, "data/weather.duckdb")
    print(day, "loaded")
