
from __future__ import annotations

import csv
import json
from datetime import date, timedelta
from decimal import Decimal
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
    """Load the approved repository contract used by production ingestion."""
    return api_pull.load_contract()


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
# Contract validation, boundaries, malformed/empty responses
# ============================================================

def test_fx_rows_are_validated_against_contract_schema():
    contract = make_contract()
    rows = api_pull.normalize_fx_records(
        [
            {
                "date": "2026-09-01",
                "base": "EGP",
                "quote": "USD",
                "rate": 0.0201,
            }
        ],
        RETRIEVED_AT,
    )

    api_pull.validate_contract_rows(
        contract,
        "fx_rates",
        rows,
        START_DATE,
        END_DATE_EXCLUSIVE,
    )

    assert set(rows[0]) == set(api_pull.FX_COLUMNS)


def test_weather_rows_are_validated_against_contract_schema():
    contract = make_contract()
    cities = api_pull.get_city_coordinates(contract)
    rows = api_pull.normalize_weather_payload(
        payload=make_weather_payload(),
        city=cities[0]["city"],
        latitude=cities[0]["latitude"],
        longitude=cities[0]["longitude"],
        start=START_DATE,
        end_exclusive=END_DATE_EXCLUSIVE,
        retrieved_at=RETRIEVED_AT,
    )

    api_pull.validate_contract_rows(
        contract,
        "weather_observations",
        rows,
        START_DATE,
        END_DATE_EXCLUSIVE,
    )

    assert set(rows[0]) == set(api_pull.WEATHER_COLUMNS)


def test_fx_rejects_end_exclusive_date_before_normalized_write(
    tmp_path,
    monkeypatch,
):
    contract = make_contract()
    payload = [
        {
            "date": "2026-11-30",
            "base": "EGP",
            "quote": "USD",
            "rate": 0.0201,
        }
    ]

    monkeypatch.setattr(api_pull, "utc_timestamp", lambda: RETRIEVED_AT)
    monkeypatch.setattr(api_pull, "path_timestamp", lambda: "20261206T000000000000Z")
    monkeypatch.setattr(
        api_pull,
        "urlopen",
        lambda *args, **kwargs: FakeResponse(json.dumps(payload).encode("utf-8")),
    )

    with pytest.raises(ValueError, match="outside"):
        api_pull.fetch_fx(contract, tmp_path)

    assert not (tmp_path / "raw" / "api" / "exchange_rates.csv").exists()


def test_empty_fx_response_writes_header_only_csv(
    tmp_path,
    monkeypatch,
):
    contract = make_contract()
    monkeypatch.setattr(api_pull, "utc_timestamp", lambda: RETRIEVED_AT)
    monkeypatch.setattr(api_pull, "path_timestamp", lambda: "20261206T000000000000Z")
    monkeypatch.setattr(
        api_pull,
        "urlopen",
        lambda *args, **kwargs: FakeResponse(b"[]"),
    )

    output_path = api_pull.fetch_fx(contract, tmp_path)
    columns, rows = read_csv(output_path)

    assert columns == api_pull.FX_COLUMNS
    assert rows == []


def test_malformed_fx_response_shows_offending_row_and_does_not_write_csv(
    tmp_path,
    monkeypatch,
):
    contract = make_contract()
    malformed_row = {
        "date": "2026-09-01",
        "base": "EGP",
        "quote": "USD",
        "rate": "not-a-number",
    }
    monkeypatch.setattr(api_pull, "utc_timestamp", lambda: RETRIEVED_AT)
    monkeypatch.setattr(api_pull, "path_timestamp", lambda: "20261206T000000000000Z")
    monkeypatch.setattr(
        api_pull,
        "urlopen",
        lambda *args, **kwargs: FakeResponse(
            json.dumps([malformed_row]).encode("utf-8")
        ),
    )

    with pytest.raises(ValueError, match="Invalid Frankfurter record") as error:
        api_pull.fetch_fx(contract, tmp_path)

    assert repr(malformed_row) in str(error.value)
    assert not (tmp_path / "raw" / "api" / "exchange_rates.csv").exists()


def test_empty_and_malformed_weather_responses_fail_loudly():
    empty_payload = {
        "daily": {
            "time": [],
            "temperature_2m_mean": [],
            "temperature_2m_max": [],
            "temperature_2m_min": [],
            "precipitation_sum": [],
            "weather_code": [],
        }
    }

    with pytest.raises(ValueError, match="dates do not match"):
        api_pull.normalize_weather_payload(
            empty_payload,
            "Test City",
            Decimal("25.0"),
            Decimal("30.0"),
            START_DATE,
            END_DATE_EXCLUSIVE,
            RETRIEVED_AT,
        )

    with pytest.raises(ValueError, match="missing daily fields"):
        api_pull.normalize_weather_payload(
            {"daily": {}},
            "Test City",
            Decimal("25.0"),
            Decimal("30.0"),
            START_DATE,
            END_DATE_EXCLUSIVE,
            RETRIEVED_AT,
        )


def test_running_full_pull_twice_replaces_normalized_snapshots_without_duplicates(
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
    weather_bytes = json.dumps(make_weather_payload()).encode("utf-8")
    fx_bytes = json.dumps(fx_payload).encode("utf-8")
    timestamp_counter = iter(
        f"20261206T000000{index:06d}Z" for index in range(100)
    )

    def mocked_urlopen(request, **kwargs):
        if "base=EGP" in request.full_url:
            return FakeResponse(fx_bytes)
        return FakeResponse(weather_bytes)

    monkeypatch.setattr(api_pull, "utc_timestamp", lambda: RETRIEVED_AT)
    monkeypatch.setattr(
        api_pull,
        "path_timestamp",
        lambda: next(timestamp_counter),
    )
    monkeypatch.setattr(api_pull, "urlopen", mocked_urlopen)

    first_result = api_pull.run_ingestion(
        contract_path="contracts/data_contract.yaml",
        output_root=tmp_path,
    )
    second_result = api_pull.run_ingestion(
        contract_path="contracts/data_contract.yaml",
        output_root=tmp_path,
    )

    assert first_result == second_result

    _, fx_rows = read_csv(Path(second_result["exchange_rates"]))
    _, weather_rows = read_csv(Path(second_result["weather_daily"]))

    assert len(fx_rows) == 2
    assert len({row["rate_date"] for row in fx_rows}) == 2
    assert len(weather_rows) == 900
    assert len({
        (row["observation_date"], row["city"])
        for row in weather_rows
    }) == 900

    raw_responses = list((tmp_path / "raw" / "api").rglob("response.json"))
    assert len(raw_responses) == 22


def test_weather_nullable_fields_follow_contract_and_bad_values_show_row():
    contract = make_contract()
    cities = api_pull.get_city_coordinates(contract)
    payload = make_weather_payload()
    payload["daily"]["temperature_2m_mean"][0] = None
    payload["daily"]["weather_code"][0] = None

    rows = api_pull.normalize_weather_payload(
        payload=payload,
        city=cities[0]["city"],
        latitude=cities[0]["latitude"],
        longitude=cities[0]["longitude"],
        start=START_DATE,
        end_exclusive=END_DATE_EXCLUSIVE,
        retrieved_at=RETRIEVED_AT,
    )
    api_pull.validate_contract_rows(
        contract,
        "weather_observations",
        rows,
        START_DATE,
        END_DATE_EXCLUSIVE,
    )
    assert rows[0]["temperature_mean"] is None
    assert rows[0]["weather_code"] is None

    malformed_payload = make_weather_payload()
    malformed_payload["daily"]["temperature_2m_mean"][0] = "not-a-number"

    with pytest.raises(ValueError, match="Invalid Open-Meteo row") as error:
        api_pull.normalize_weather_payload(
            payload=malformed_payload,
            city=cities[0]["city"],
            latitude=cities[0]["latitude"],
            longitude=cities[0]["longitude"],
            start=START_DATE,
            end_exclusive=END_DATE_EXCLUSIVE,
            retrieved_at=RETRIEVED_AT,
        )

    assert "not-a-number" in str(error.value)


# ============================================================
# END OF FILE
# ============================================================