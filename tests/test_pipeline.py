import duckdb
import pytest

from weather_elt import pipeline


class FakeResponse:
    def __init__(self, day, temp_max):
        self.data = {"daily": {"time": [day], "temperature_2m_max": [temp_max],
                               "temperature_2m_min": [10.0], "precipitation_sum": [1.0]}}

    def raise_for_status(self):
        pass

    def json(self):
        return self.data


class FakeSession:
    def __init__(self, temp_max=20.0):
        self.temp_max = temp_max

    def get(self, url, params, timeout):
        return FakeResponse(params["start_date"], self.temp_max)


def run(tmp_path, day, temp_max=20.0):
    db = tmp_path / "w.duckdb"
    pipeline.extract(day, tmp_path / "raw", FakeSession(temp_max))
    pipeline.load(day, tmp_path / "raw", db)
    pipeline.transform(db)
    pipeline.check_quality(day, db)
    return db


def test_rerun_updates_without_duplicating(tmp_path):
    run(tmp_path, "2026-01-01", 20.0)
    db = run(tmp_path, "2026-01-01", 25.0)
    with duckdb.connect(str(db)) as con:
        assert con.execute("SELECT COUNT(*), MAX(temp_max) FROM mart_city_weather").fetchone() == (3, 25.0)


def test_rolling_average(tmp_path):
    run(tmp_path, "2026-01-01", 20.0)
    db = run(tmp_path, "2026-01-02", 30.0)
    with duckdb.connect(str(db)) as con:
        value = con.execute("""SELECT temp_max_7d_avg FROM mart_city_weather
            WHERE city = 'delhi' AND observed_date = DATE '2026-01-02'""").fetchone()[0]
    assert value == 25.0


def test_impossible_values_fail_the_run(tmp_path):
    with pytest.raises(ValueError):
        run(tmp_path, "2026-01-01", temp_max=5.0)
