
from __future__ import annotations

import csv
import json
from datetime import date, timedelta
from email.message import Message
from pathlib import Path
from urllib.error import HTTPError
from unittest.mock import Mock

import pytest

from src.ingestion import api_pull


# ============================================================
# Test helpers
# ============================================================

START_DATE = date(2026, 9, 1)
END_DATE_EXCLUSIVE = date(2026, 11, 30)

RETRIEVED_AT = "2026-12-06T00:00:00Z"


class FakeResponse:
    """Minimal mocked urllib response."""

    def __init__(self, body: bytes, status: int = 200):
        self.body = body
        self.status = status

    def read(self):
        return self.body

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False


def make_contract():
    """Create a minimal valid contract for API ingestion tests."""

    cities = [
        {
            "city": f"Test City {index}",
            "latitude": 25.0 + index,
            "longitude": 30.0 + index,
        }
        for index in range(10)
    ]

    return {
        "contract": {
            "version": "0.5.0",
            "status": "approved",
        },
        "dataset_profile": {
            "phase_1": {
                "window_start_date": "2026-09-01",
                "window_end_exclusive": "2026-11-30",
            }
        },
        "raw_landing_paths": {
            "paths": {
                "api": {
                    "historical_window": {
                        "start_date": "2026-09-01",
                        "end_date_exclusive": "2026-11-30",
                    },
                    "fx_rates": {
                        "normalized_file": (
                            "raw/api/exchange_rates.csv"
                        ),
                        "raw_response_path": (
                            "raw/api/fx_rates/"
                            "start_date=<date>/"
                            "end_date_exclusive=<date>/"
                            "retrieved_at_utc=<timestamp>/"
                            "response.json"
                        ),
                    },
                    "weather_observations": {
                        "normalized_file": (
                            "raw/api/weather_daily.csv"
                        ),
                        "raw_response_path": (
                            "raw/api/weather_observations/"
                            "city=<city>/"
                            "start_date=<date>/"
                            "end_date_exclusive=<date>/"
                            "retrieved_at_utc=<timestamp>/"
                            "response.json"
                        ),
                    },
                }
            }
        },
        "reference_entities": {
            "city_coordinates": {
                "rows": cities,
            }
        },
    }


def make_weather_payload():
    """Create 90 days of valid mocked weather data."""

    dates = [
        (
            START_DATE + timedelta(days=offset)
        ).isoformat()
        for offset in range(
            (END_DATE_EXCLUSIVE - START_DATE).days
        )
    ]

    count = len(dates)

    return {
        "daily": {
            "time": dates,
            "temperature_2m_mean": [20.0] * count,
            "temperature_2m_max": [25.0] * count,
            "temperature_2m_min": [15.0] * count,
            "precipitation_sum": [0.5] * count,
            "weather_code": [1] * count,
        }
    }


def read_csv(path: Path):
    with path.open(
        encoding="utf-8-sig",
        newline="",
    ) as file:
        reader = csv.DictReader(file)
        rows = list(reader)
        columns = reader.fieldnames

    return columns, rows


# ============================================================
# Test 1: Raw response saved before JSON parsing
# ============================================================

def test_raw_response_saved_before_json_parsing(
    tmp_path,
    monkeypatch,
):
    raw_path = (
        tmp_path
        / "raw"
        / "api"
        / "test"
        / "response.json"
    )

    invalid_json = b"{ invalid json response"

    monkeypatch.setattr(
        api_pull,
        "urlopen",
        lambda *args, **kwargs: FakeResponse(invalid_json),
    )

    original_json_loads = json.loads
    parsing_observed = {"called": False}

    def checked_json_loads(data, *args, **kwargs):
        # The raw response must already exist before parsing.
        assert raw_path.exists()
        assert raw_path.read_bytes() == invalid_json

        parsing_observed["called"] = True

        return original_json_loads(
            data,
            *args,
            **kwargs,
        )

    monkeypatch.setattr(
        api_pull.json,
        "loads",
        checked_json_loads,
    )

    with pytest.raises(ValueError, match="Invalid JSON response"):
        api_pull.request_and_archive(
            url="https://mock.example/api",
            params={"test": "true"},
            raw_response_path=raw_path,
            source_name="Mock API",
            retrieved_at=RETRIEVED_AT,
            retries=0,
        )

    assert parsing_observed["called"] is True
    assert raw_path.exists()
    assert raw_path.read_bytes() == invalid_json

    metadata_path = raw_path.parent / "metadata.json"

    assert metadata_path.exists()

    metadata = json.loads(
        metadata_path.read_text(encoding="utf-8")
    )

    assert metadata["source_name"] == "Mock API"
    assert metadata["http_status"] == 200


# ============================================================
# Test 2: Retry on HTTP 503
# ============================================================

def test_request_and_archive_retries_on_503(
    tmp_path,
    monkeypatch,
):
    raw_path = tmp_path / "raw" / "response.json"

    valid_payload = [
        {
            "date": "2026-09-01",
            "base": "EGP",
            "quote": "USD",
            "rate": 0.0201,
        }
    ]

    response_bytes = json.dumps(
        valid_payload
    ).encode("utf-8")

    headers = Message()

    service_unavailable = HTTPError(
        url="https://mock.example/api",
        code=503,
        msg="Service Unavailable",
        hdrs=headers,
        fp=None,
    )

    mocked_urlopen = Mock(
        side_effect=[
            service_unavailable,
            FakeResponse(response_bytes),
        ]
    )

    monkeypatch.setattr(
        api_pull,
        "urlopen",
        mocked_urlopen,
    )

    mocked_sleep = Mock()

    monkeypatch.setattr(
        api_pull.time,
        "sleep",
        mocked_sleep,
    )

    result = api_pull.request_and_archive(
        url="https://mock.example/api",
        params={"test": "true"},
        raw_response_path=raw_path,
        source_name="Mock API",
        retrieved_at=RETRIEVED_AT,
        retries=1,
    )

    assert result == valid_payload

    assert mocked_urlopen.call_count == 2
    assert mocked_sleep.call_count == 1

    assert raw_path.exists()
    assert json.loads(
        raw_path.read_text(encoding="utf-8")
    ) == valid_payload


# ============================================================
# Test 3: FX EGP to USD columns and values
# ============================================================

def test_fetch_fx_egp_to_usd_columns(
    tmp_path,
    monkeypatch,
):
    contract = make_contract()

    fx_payload = [
        {
            "date": "2026-09-01",
            "base": "EGP",
            "quote": "USD",
            "rate": 0.0201,
        },
        {
            "date": "2026-09-02",
            "base": "EGP",
            "quote": "USD",
            "rate": 0.0202,
        },
    ]

    response_bytes = json.dumps(
        fx_payload
    ).encode("utf-8")

    monkeypatch.setattr(
        api_pull,
        "utc_timestamp",
        lambda: RETRIEVED_AT,
    )

    monkeypatch.setattr(
        api_pull,
        "path_timestamp",
        lambda: "20261206T000000Z",
    )

    monkeypatch.setattr(
        api_pull,
        "urlopen",
        lambda *args, **kwargs: FakeResponse(response_bytes),
    )

    output_path = api_pull.fetch_fx(
        contract=contract,
        output_root=tmp_path,
    )

    assert output_path.exists()

    columns, rows = read_csv(output_path)

    assert columns == api_pull.FX_COLUMNS

    assert len(rows) == 2

    assert rows[0]["rate_date"] == "2026-09-01"
    assert rows[0]["base_currency_code"] == "EGP"
    assert rows[0]["target_currency_code"] == "USD"
    assert rows[0]["exchange_rate"] == "0.0201"

    assert rows[1]["rate_date"] == "2026-09-02"
    assert rows[1]["base_currency_code"] == "EGP"
    assert rows[1]["target_currency_code"] == "USD"

    assert all(
        row["source_name"] == api_pull.FX_SOURCE_NAME
        for row in rows
    )

    assert all(
        row["retrieved_at"] == RETRIEVED_AT
        for row in rows
    )

    raw_files = list(
        (tmp_path / "raw" / "api" / "fx_rates").rglob(
            "response.json"
        )
    )

    assert len(raw_files) == 1


# ============================================================
# Test 4: Weather 10 cities x 90 days = 900 rows
# ============================================================

def test_fetch_weather_10_cities_90_days_900_rows(
    tmp_path,
    monkeypatch,
):
    contract = make_contract()

    weather_payload = make_weather_payload()

    response_bytes = json.dumps(
        weather_payload
    ).encode("utf-8")

    monkeypatch.setattr(
        api_pull,
        "utc_timestamp",
        lambda: RETRIEVED_AT,
    )

    monkeypatch.setattr(
        api_pull,
        "path_timestamp",
        lambda: "20261206T000000Z",
    )

    mocked_urlopen = Mock(
        side_effect=lambda *args, **kwargs: FakeResponse(
            response_bytes
        )
    )

    monkeypatch.setattr(
        api_pull,
        "urlopen",
        mocked_urlopen,
    )

    output_path = api_pull.fetch_weather(
        contract=contract,
        output_root=tmp_path,
    )

    assert output_path.exists()

    columns, rows = read_csv(output_path)

    assert columns == api_pull.WEATHER_COLUMNS

    # 10 cities x 90 dates = 900 rows.
    assert len(rows) == 900

    # One HTTP request for each city.
    assert mocked_urlopen.call_count == 10

    cities = {
        row["city"]
        for row in rows
    }

    assert len(cities) == 10

    # Each city must have exactly 90 daily observations.
    for city in cities:
        city_rows = [
            row for row in rows
            if row["city"] == city
        ]

        assert len(city_rows) == 90

    # Validate the complete date window.
    dates = {
        row["observation_date"]
        for row in rows
    }

    assert len(dates) == 90
    assert min(dates) == "2026-09-01"
    assert max(dates) == "2026-11-29"

    # Validate weather fields.
    assert all(
        row["temperature_mean"] == "20.0"
        for row in rows
    )

    assert all(
        row["temperature_max"] == "25.0"
        for row in rows
    )

    assert all(
        row["temperature_min"] == "15.0"
        for row in rows
    )

    assert all(
        row["source_name"] == api_pull.WEATHER_SOURCE_NAME
        for row in rows
    )

    assert all(
        row["retrieved_at"] == RETRIEVED_AT
        for row in rows
    )

    # Verify that all 10 original responses were archived.
    raw_files = list(
        (
            tmp_path
            / "raw"
            / "api"
            / "weather_observations"
        ).rglob("response.json")
    )

    assert len(raw_files) == 10


# ============================================================
# END OF FILE
# ============================================================