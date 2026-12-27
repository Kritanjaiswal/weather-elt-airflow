"""Extract daily weather from the Open-Meteo archive API, load into DuckDB, build a mart."""
import json
from pathlib import Path

import duckdb
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

API_URL = "https://archive-api.open-meteo.com/v1/archive"
CITIES = {"delhi": (28.61, 77.21), "mumbai": (19.08, 72.88), "bengaluru": (12.97, 77.59)}
FIELDS = ["temperature_2m_max", "temperature_2m_min", "precipitation_sum"]


def make_session():
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def extract(day, raw_dir, session=None):
    """Save one raw JSON file per city for the given date (YYYY-MM-DD)."""
    session = session or make_session()
    folder = Path(raw_dir) / day
    folder.mkdir(parents=True, exist_ok=True)
    for city, (lat, lon) in CITIES.items():
        response = session.get(API_URL, timeout=30, params={
            "latitude": lat, "longitude": lon, "start_date": day, "end_date": day,
            "daily": ",".join(FIELDS), "timezone": "Asia/Kolkata"})
        response.raise_for_status()
        (folder / f"{city}.json").write_text(json.dumps(response.json()))
    return str(folder)


def load(day, raw_dir, db_path):
    """Upsert the raw files into the staging table. Safe to re-run."""
    rows = []
    for city in CITIES:
        daily = json.loads((Path(raw_dir) / day / f"{city}.json").read_text())["daily"]
        for i, observed in enumerate(daily["time"]):
            rows.append((city, observed, *(daily[f][i] for f in FIELDS)))
    with duckdb.connect(str(db_path)) as con:
        con.execute("""CREATE TABLE IF NOT EXISTS stg_weather (
            city VARCHAR, observed_date DATE, temp_max DOUBLE, temp_min DOUBLE,
            precipitation_mm DOUBLE, PRIMARY KEY (city, observed_date))""")
        con.executemany("INSERT OR REPLACE INTO stg_weather VALUES (?, ?, ?, ?, ?)", rows)
    return len(rows)


def transform(db_path):
    with duckdb.connect(str(db_path)) as con:
        con.execute("""CREATE OR REPLACE TABLE mart_city_weather AS
            SELECT city, observed_date, temp_max, temp_min, precipitation_mm,
                   temp_max - temp_min AS temp_range,
                   AVG(temp_max) OVER last_7_days AS temp_max_7d_avg,
                   SUM(precipitation_mm) OVER last_7_days AS precipitation_7d_mm
            FROM stg_weather
            WINDOW last_7_days AS (PARTITION BY city ORDER BY observed_date
                RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW)""")


def check_quality(day, db_path):
    """Fail the run if the day is incomplete or has impossible values."""
    with duckdb.connect(str(db_path)) as con:
        total, bad = con.execute("""
            SELECT COUNT(*), COUNT(*) FILTER (WHERE temp_max IS NULL OR temp_min IS NULL
                OR precipitation_mm IS NULL OR temp_max < temp_min OR precipitation_mm < 0)
            FROM stg_weather WHERE observed_date = ?""", [day]).fetchone()
    if total != len(CITIES) or bad:
        raise ValueError(f"{day}: expected {len(CITIES)} rows, got {total}; {bad} invalid")
