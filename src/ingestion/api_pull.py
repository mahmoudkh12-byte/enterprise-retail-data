from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import yaml

# ============================================================
# Configuration
# ============================================================

FRANKFURTER_URL = "https://api.frankfurter.dev/v2/rates"
OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"

FX_SOURCE_NAME = "Frankfurter V2"
WEATHER_SOURCE_NAME = "Open-Meteo Historical Weather API"

USER_AGENT = "EnterpriseRetailDataPlatform/1.0"
REQUEST_TIMEOUT = 60
MAX_RETRIES = 4

FX_COLUMNS = [
    "rate_date",
    "base_currency_code",
    "target_currency_code",
    "exchange_rate",
    "source_name",
    "retrieved_at",
]

WEATHER_COLUMNS = [
    "observation_date",
    "city",
    "latitude",
    "longitude",
    "temperature_mean",
    "temperature_max",
    "temperature_min",
    "rainfall",
    "weather_code",
    "source_name",
    "retrieved_at",
]

logger = logging.getLogger("api_pull")


# ============================================================
# General helpers
# ============================================================


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_timestamp() -> str:
    return utc_now().isoformat(timespec="seconds").replace("+00:00", "Z")


def path_timestamp() -> str:
    # Microseconds prevent same-second reruns from colliding in immutable Raw.
    return utc_now().strftime("%Y%m%dT%H%M%S%fZ")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def decimal_string(value: Any) -> str:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"Invalid numeric value: {value}") from exc

    if not number.is_finite():
        raise ValueError(f"Non-finite numeric value: {value}")

    return format(number, "f")


def parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Invalid ISO date: {value}") from exc


def city_slug(city: str) -> str:
    slug = re.sub(r"[^a-zA-Z0-9_-]+", "_", city.strip())
    return slug.strip("_").lower()


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", encoding="utf-8") as file:
        json.dump(
            payload,
            file,
            ensure_ascii=False,
            indent=2,
        )


def write_csv(
    path: Path,
    columns: list[str],
    rows: list[dict[str, Any]],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = path.with_name(f".{path.name}.tmp")

    try:
        with temporary_path.open(
            "w",
            encoding="utf-8-sig",
            newline="",
        ) as file:
            writer = csv.DictWriter(
                file,
                fieldnames=columns,
                extrasaction="raise",
            )

            writer.writeheader()
            writer.writerows(rows)

        # Replace the normalized snapshot as one operation; never append
        # reruns.
        os.replace(temporary_path, path)
    finally:
        if temporary_path.exists():
            temporary_path.unlink()

    logger.info("CSV saved: %s | rows=%s", path, len(rows))


# ============================================================
# Contract loading and validation
# ============================================================


def load_contract(
    contract_path: str | Path = "contracts/data_contract.yaml",
) -> dict[str, Any]:

    contract_path = Path(contract_path)

    if not contract_path.exists():
        raise FileNotFoundError(f"Contract file not found: {contract_path}")

    with contract_path.open(encoding="utf-8") as file:
        contract = yaml.safe_load(file)

    if not isinstance(contract, dict):
        raise ValueError("Contract must be a YAML dictionary.")

    contract_info = contract.get("contract", {})

    version = str(contract_info.get("version", ""))
    status = str(contract_info.get("status", "")).lower()

    if version != "0.5.0":
        raise ValueError(f"Expected contract version 0.5.0, found {version}")

    if status != "approved":
        raise ValueError(
            f"Contract must be approved. Current status: {status}"
        )

    return contract


def get_phase_window(
    contract: dict[str, Any],
) -> tuple[date, date]:

    try:
        phase = contract["dataset_profile"]["phase_1"]

        start = parse_date(phase["window_start_date"])
        end_exclusive = parse_date(phase["window_end_exclusive"])

    except (KeyError, TypeError) as exc:
        raise ValueError(
            "Contract is missing the Phase 1 date window."
        ) from exc

    if start >= end_exclusive:
        raise ValueError("Invalid Phase 1 date window.")

    return start, end_exclusive


def get_api_paths(contract: dict[str, Any]) -> dict[str, Any]:

    try:
        api_paths = contract["raw_landing_paths"]["paths"]["api"]

    except (KeyError, TypeError) as exc:
        raise ValueError(
            "Contract is missing raw_landing_paths.paths.api."
        ) from exc

    required = {
        "historical_window",
        "fx_rates",
        "weather_observations",
    }

    missing = required - set(api_paths)

    if missing:
        raise ValueError(f"Missing API path configuration: {sorted(missing)}")

    return api_paths


def validate_api_window(
    contract: dict[str, Any],
    api_paths: dict[str, Any],
) -> tuple[date, date]:

    start, end_exclusive = get_phase_window(contract)

    api_window = api_paths["historical_window"]

    api_start = parse_date(api_window["start_date"])
    api_end = parse_date(api_window["end_date_exclusive"])

    if (start, end_exclusive) != (api_start, api_end):
        raise ValueError(
            "API historical window does not match Phase 1 window."
        )

    return start, end_exclusive


def get_city_coordinates(
    contract: dict[str, Any],
) -> list[dict[str, Any]]:

    try:
        cities = contract["reference_entities"]["city_coordinates"]["rows"]

    except (KeyError, TypeError) as exc:
        raise ValueError("Contract is missing city_coordinates.rows.") from exc

    if not isinstance(cities, list) or not cities:
        raise ValueError("City coordinates must be a non-empty list.")

    normalized = []

    for city in cities:
        try:
            name = str(city["city"])
            latitude = Decimal(str(city["latitude"]))
            longitude = Decimal(str(city["longitude"]))

        except (KeyError, InvalidOperation, ValueError) as exc:
            raise ValueError(
                f"Invalid city coordinate record: {city}"
            ) from exc

        if not name.strip():
            raise ValueError("City name cannot be empty.")

        if not (-90 <= latitude <= 90):
            raise ValueError(f"Invalid latitude for {name}.")

        if not (-180 <= longitude <= 180):
            raise ValueError(f"Invalid longitude for {name}.")

        normalized.append(
            {
                "city": name,
                "latitude": latitude,
                "longitude": longitude,
            }
        )

    return normalized


def _decimal_fits_contract(value: Any, type_name: str) -> bool:
    match = re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", type_name)
    if not match:
        return False

    precision, scale = map(int, match.groups())

    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return False

    if not number.is_finite():
        return False

    digits = number.as_tuple().digits
    exponent = number.as_tuple().exponent
    fractional_digits = max(-exponent, 0)
    integer_digits = max(len(digits) + exponent, 0)

    return (
        fractional_digits <= scale
        and integer_digits <= precision - scale
        and len(digits) <= precision
    )


def validate_contract_rows(
    contract: dict[str, Any],
    entity_name: str,
    rows: list[dict[str, Any]],
    start: date,
    end_exclusive: date,
) -> None:
    """Validate normalized rows against contract entities."""
    try:
        entity = contract["source_entities"][entity_name]
        columns = entity["columns"]
        primary_key = entity["primary_key"]
    except (KeyError, TypeError) as exc:
        raise ValueError(
            f"Contract schema is missing for entity {entity_name}."
        ) from exc

    schema_by_name = {column["name"]: column for column in columns}
    expected_columns = set(schema_by_name)
    seen_keys = set()
    date_column = (
        "rate_date" if entity_name == "fx_rates" else "observation_date"
    )

    for row_number, row in enumerate(rows, start=1):
        try:
            if not isinstance(row, dict):
                raise ValueError("Row must be a dictionary.")

            actual_columns = set(row)
            if actual_columns != expected_columns:
                raise ValueError(
                    f"Column mismatch; missing="
                    f"{sorted(expected_columns - actual_columns)}, "
                    f"extra={sorted(actual_columns - expected_columns)}"
                )

            for name, column in schema_by_name.items():
                value = row[name]
                type_name = str(column["type"]).upper()

                if value is None:
                    if not column.get("nullable", False):
                        raise ValueError(f"{name} cannot be null.")
                    continue

                if type_name == "STRING":
                    if not isinstance(value, str):
                        raise ValueError(f"{name} must be STRING.")
                elif type_name == "DATE":
                    if (
                        not isinstance(value, str)
                        or parse_date(value).isoformat() != value
                    ):
                        raise ValueError(f"{name} must be an ISO DATE string.")
                elif type_name == "TIMESTAMP":
                    if not isinstance(value, str):
                        raise ValueError(f"{name} must be a TIMESTAMP string.")
                    parsed = datetime.fromisoformat(
                        value.replace("Z", "+00:00")
                    )
                    if column.get(
                        "timezone"
                    ) == "UTC" and parsed.utcoffset() != timedelta(0):
                        raise ValueError(f"{name} must use UTC.")
                elif type_name.startswith("DECIMAL("):
                    if not _decimal_fits_contract(value, type_name):
                        raise ValueError(f"{name} does not fit {type_name}.")
                elif type_name == "INT":
                    if isinstance(value, bool) or not isinstance(value, int):
                        raise ValueError(f"{name} must be INT.")
                else:
                    raise ValueError(
                        f"Unsupported contract type {type_name} for {name}."
                    )

                allowed_values = column.get("allowed_values")
                if allowed_values is not None and value not in allowed_values:
                    raise ValueError(
                        f"{name} value {value!r} is not in {allowed_values!r}."
                    )

                constraint = column.get("constraint")
                if constraint:
                    number = Decimal(str(value))
                    if constraint == "> 0" and not number > 0:
                        raise ValueError(f"{name} must be > 0.")
                    if constraint == ">= 0" and not number >= 0:
                        raise ValueError(f"{name} must be >= 0.")

            row_date = parse_date(row[date_column])
            if not start <= row_date < end_exclusive:
                raise ValueError(
                    f"{date_column} {row_date} is outside "
                    f"[{start}, {end_exclusive})."
                )

            key = tuple(row[name] for name in primary_key)
            if key in seen_keys:
                raise ValueError(f"Duplicate primary key: {key!r}.")
            seen_keys.add(key)

        except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
            raise ValueError(
                f"Contract validation failed for {entity_name} "
                f"row {row_number}: "
                f"{row!r}. Reason: {exc}"
            ) from exc


# ============================================================
# Raw response paths
# ============================================================


def build_fx_raw_path(
    config: dict[str, Any],
    start: date,
    end_exclusive: date,
    timestamp: str,
) -> str:

    template = config["raw_response_path"]

    return (
        template.replace("<date>", start.isoformat(), 1)
        .replace("<date>", end_exclusive.isoformat(), 1)
        .replace("<timestamp>", timestamp)
    )


def build_weather_raw_path(
    config: dict[str, Any],
    city: str,
    start: date,
    end_exclusive: date,
    timestamp: str,
) -> str:

    template = config["raw_response_path"]

    return (
        template.replace("<city>", city_slug(city))
        .replace("<date>", start.isoformat(), 1)
        .replace("<date>", end_exclusive.isoformat(), 1)
        .replace("<timestamp>", timestamp)
    )


# ============================================================
# HTTP request and raw archiving
# ============================================================


def request_and_archive(
    url: str,
    params: dict[str, Any],
    raw_response_path: Path,
    source_name: str,
    retrieved_at: str,
    retries: int = MAX_RETRIES,
) -> dict[str, Any]:

    query_string = urlencode(params, doseq=True)
    request_url = f"{url}?{query_string}"

    request = Request(
        request_url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
        },
        method="GET",
    )

    last_error = None

    for attempt in range(retries + 1):

        try:
            with urlopen(
                request,
                timeout=REQUEST_TIMEOUT,
            ) as response:

                status = response.status
                response_bytes = response.read()

            if status != 200:
                raise RuntimeError(f"Unexpected HTTP status: {status}")

            # Archive original response before parsing.
            raw_response_path.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            if raw_response_path.exists():
                raise FileExistsError(
                    f"Refusing to overwrite raw response: "
                    f"{raw_response_path}"
                )

            raw_response_path.write_bytes(response_bytes)

            checksum = sha256_bytes(response_bytes)

            metadata = {
                "source_name": source_name,
                "request_url": request_url,
                "request_params": params,
                "retrieved_at": retrieved_at,
                "http_status": status,
                "sha256": checksum,
                "response_file": raw_response_path.name,
            }

            write_json(
                raw_response_path.parent / "metadata.json",
                metadata,
            )

            try:
                payload = json.loads(response_bytes.decode("utf-8"))

            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError(
                    f"Invalid JSON response from {source_name}. "
                    f"Raw response was preserved at {raw_response_path}"
                ) from exc

            logger.info(
                "Archived response: %s",
                raw_response_path,
            )

            return payload

        except HTTPError as exc:

            last_error = exc

            if exc.code not in (429, 500, 502, 503, 504):
                raise

            retry_after = exc.headers.get("Retry-After")

            if retry_after:
                try:
                    wait_seconds = float(retry_after)
                except ValueError:
                    wait_seconds = 2**attempt
            else:
                wait_seconds = 2**attempt

        except (URLError, TimeoutError) as exc:

            last_error = exc
            wait_seconds = 2**attempt

        if attempt < retries:
            logger.warning(
                "Request failed. Retry %s/%s in %s seconds.",
                attempt + 1,
                retries,
                wait_seconds,
            )
            time.sleep(wait_seconds)

    raise RuntimeError(
        f"Request failed after {retries + 1} attempts: {last_error}"
    ) from last_error


# ============================================================
# FX normalization
# ============================================================


def normalize_fx_records(
    payload: Any,
    retrieved_at: str,
) -> list[dict[str, Any]]:

    if not isinstance(payload, list):
        raise ValueError("Frankfurter response must be a list.")

    rows = []
    seen_keys = set()

    for record in payload:

        try:
            rate_date = parse_date(record["date"])
            base = str(record["base"]).upper()
            quote = str(record["quote"]).upper()
            rate = Decimal(str(record["rate"]))

        except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
            raise ValueError(f"Invalid Frankfurter record: {record}") from exc

        if base != "EGP" or quote != "USD":
            raise ValueError(
                f"Invalid Frankfurter record: {record!r}. "
                f"Unexpected currency pair: {base}/{quote}"
            )

        if not rate.is_finite() or rate <= 0:
            raise ValueError(
                f"Invalid Frankfurter record: {record!r}. "
                f"Exchange rate must be finite and > 0."
            )

        key = (
            rate_date,
            base,
            quote,
        )

        if key in seen_keys:
            raise ValueError(
                f"Invalid Frankfurter record: {record!r}. "
                f"Duplicate FX key: {key}"
            )

        seen_keys.add(key)

        rows.append(
            {
                "rate_date": rate_date.isoformat(),
                "base_currency_code": base,
                "target_currency_code": quote,
                "exchange_rate": decimal_string(rate),
                "source_name": FX_SOURCE_NAME,
                "retrieved_at": retrieved_at,
            }
        )

    rows.sort(key=lambda row: row["rate_date"])

    return rows


def fetch_fx(
    contract: dict[str, Any],
    output_root: Path,
) -> Path:

    api_paths = get_api_paths(contract)
    start, end_exclusive = validate_api_window(
        contract,
        api_paths,
    )

    config = api_paths["fx_rates"]

    end_inclusive = end_exclusive - timedelta(days=1)

    retrieved_at = utc_timestamp()
    timestamp = path_timestamp()

    raw_relative_path = build_fx_raw_path(
        config,
        start,
        end_exclusive,
        timestamp,
    )

    raw_path = output_root / raw_relative_path

    params = {
        "base": "EGP",
        "quotes": "USD",
        "from": start.isoformat(),
        "to": end_inclusive.isoformat(),
    }

    payload = request_and_archive(
        url=FRANKFURTER_URL,
        params=params,
        raw_response_path=raw_path,
        source_name=FX_SOURCE_NAME,
        retrieved_at=retrieved_at,
    )

    rows = normalize_fx_records(
        payload,
        retrieved_at,
    )
    validate_contract_rows(
        contract,
        "fx_rates",
        rows,
        start,
        end_exclusive,
    )

    normalized_path = output_root / config["normalized_file"]

    write_csv(
        normalized_path,
        FX_COLUMNS,
        rows,
    )

    logger.info(
        "FX ingestion completed. Rows: %s",
        len(rows),
    )

    return normalized_path


# ============================================================
# Weather normalization
# ============================================================


def normalize_weather_payload(
    payload: dict[str, Any],
    city: str,
    latitude: Decimal,
    longitude: Decimal,
    start: date,
    end_exclusive: date,
    retrieved_at: str,
) -> list[dict[str, Any]]:

    if not isinstance(payload, dict):
        raise ValueError("Weather response must be a dictionary.")

    try:
        daily = payload["daily"]

        dates = daily["time"]
        mean_values = daily["temperature_2m_mean"]
        max_values = daily["temperature_2m_max"]
        min_values = daily["temperature_2m_min"]
        rainfall_values = daily["precipitation_sum"]
        weather_codes = daily["weather_code"]

    except (KeyError, TypeError) as exc:
        raise ValueError(
            f"Weather response is missing daily fields for {city}."
        ) from exc

    arrays = [
        dates,
        mean_values,
        max_values,
        min_values,
        rainfall_values,
        weather_codes,
    ]

    if not all(isinstance(values, list) for values in arrays):
        raise ValueError(f"Weather daily values must be lists for {city}.")

    lengths = {len(values) for values in arrays}

    if len(lengths) != 1:
        raise ValueError(f"Weather arrays have different lengths for {city}.")

    expected_dates = [
        (start + timedelta(days=offset)).isoformat()
        for offset in range((end_exclusive - start).days)
    ]

    if dates != expected_dates:
        raise ValueError(
            f"Weather dates do not match the requested window " f"for {city}."
        )

    rows = []

    for index, observation_date in enumerate(dates):

        mean_value = mean_values[index]
        max_value = max_values[index]
        min_value = min_values[index]
        rainfall_value = rainfall_values[index]
        weather_code_value = weather_codes[index]

        try:
            mean_temp = (
                Decimal(str(mean_value)) if mean_value is not None else None
            )
            max_temp = (
                Decimal(str(max_value)) if max_value is not None else None
            )
            min_temp = (
                Decimal(str(min_value)) if min_value is not None else None
            )
            rainfall = (
                Decimal(str(rainfall_value))
                if rainfall_value is not None
                else None
            )
        except (InvalidOperation, ValueError, TypeError) as exc:
            offending_row = {
                "observation_date": observation_date,
                "city": city,
                "temperature_mean": mean_value,
                "temperature_max": max_value,
                "temperature_min": min_value,
                "rainfall": rainfall_value,
                "weather_code": weather_code_value,
            }
            raise ValueError(
                f"Invalid Open-Meteo row: {offending_row!r}"
            ) from exc

        offending_row = {
            "observation_date": observation_date,
            "city": city,
            "latitude": decimal_string(latitude),
            "longitude": decimal_string(longitude),
            "temperature_mean": mean_value,
            "temperature_max": max_value,
            "temperature_min": min_value,
            "rainfall": rainfall_value,
            "weather_code": weather_code_value,
        }

        numeric_values = [
            value
            for value in (mean_temp, max_temp, min_temp, rainfall)
            if value is not None
        ]
        if any(not value.is_finite() for value in numeric_values):
            raise ValueError(
                f"Invalid Open-Meteo row: {offending_row!r}. "
                "Numeric values must be finite."
            )

        if rainfall is not None and rainfall < 0:
            raise ValueError(
                f"Invalid Open-Meteo row: {offending_row!r}. "
                "Rainfall cannot be negative."
            )

        if all(value is not None for value in (min_temp, mean_temp, max_temp)):
            if min_temp > mean_temp or mean_temp > max_temp:
                raise ValueError(
                    f"Invalid Open-Meteo row: {offending_row!r}. "
                    "Minimum, mean, and maximum temperatures are inconsistent."
                )

        try:
            if isinstance(weather_code_value, bool):
                raise ValueError("Boolean is not a weather code.")
            if (
                isinstance(weather_code_value, float)
                and not weather_code_value.is_integer()
            ):
                raise ValueError("Fractional value is not a weather code.")
            weather_code = (
                int(weather_code_value)
                if weather_code_value is not None
                else None
            )
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"Invalid Open-Meteo row: {offending_row!r}. "
                "Weather code must be an integer."
            ) from exc

        rows.append(
            {
                "observation_date": observation_date,
                "city": city,
                "latitude": decimal_string(latitude),
                "longitude": decimal_string(longitude),
                "temperature_mean": (
                    decimal_string(mean_temp)
                    if mean_temp is not None
                    else None
                ),
                "temperature_max": (
                    decimal_string(max_temp) if max_temp is not None else None
                ),
                "temperature_min": (
                    decimal_string(min_temp) if min_temp is not None else None
                ),
                "rainfall": (
                    decimal_string(rainfall) if rainfall is not None else None
                ),
                "weather_code": weather_code,
                "source_name": WEATHER_SOURCE_NAME,
                "retrieved_at": retrieved_at,
            }
        )

    return rows


def fetch_weather(
    contract: dict[str, Any],
    output_root: Path,
) -> Path:

    api_paths = get_api_paths(contract)

    start, end_exclusive = validate_api_window(
        contract,
        api_paths,
    )

    config = api_paths["weather_observations"]

    cities = get_city_coordinates(contract)

    all_rows = []

    end_inclusive = end_exclusive - timedelta(days=1)

    for city_info in cities:

        city = city_info["city"]
        latitude = city_info["latitude"]
        longitude = city_info["longitude"]

        retrieved_at = utc_timestamp()
        timestamp = path_timestamp()

        raw_relative_path = build_weather_raw_path(
            config,
            city,
            start,
            end_exclusive,
            timestamp,
        )

        raw_path = output_root / raw_relative_path

        params = {
            "latitude": decimal_string(latitude),
            "longitude": decimal_string(longitude),
            "start_date": start.isoformat(),
            "end_date": end_inclusive.isoformat(),
            "daily": (
                "temperature_2m_mean,"
                "temperature_2m_max,"
                "temperature_2m_min,"
                "precipitation_sum,"
                "weather_code"
            ),
            "temperature_unit": "celsius",
            "precipitation_unit": "mm",
            "timezone": "Africa/Cairo",
        }

        logger.info("Fetching weather for %s", city)

        payload = request_and_archive(
            url=OPEN_METEO_URL,
            params=params,
            raw_response_path=raw_path,
            source_name=WEATHER_SOURCE_NAME,
            retrieved_at=retrieved_at,
        )

        city_rows = normalize_weather_payload(
            payload=payload,
            city=city,
            latitude=latitude,
            longitude=longitude,
            start=start,
            end_exclusive=end_exclusive,
            retrieved_at=retrieved_at,
        )

        all_rows.extend(city_rows)

    expected_rows = len(cities) * (end_exclusive - start).days

    if len(all_rows) != expected_rows:
        raise ValueError(
            f"Expected {expected_rows} weather rows, "
            f"received {len(all_rows)}."
        )

    keys = [(row["observation_date"], row["city"]) for row in all_rows]

    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate weather primary keys detected.")

    validate_contract_rows(
        contract,
        "weather_observations",
        all_rows,
        start,
        end_exclusive,
    )

    normalized_path = output_root / config["normalized_file"]

    write_csv(
        normalized_path,
        WEATHER_COLUMNS,
        all_rows,
    )

    logger.info(
        "Weather ingestion completed. Rows: %s",
        len(all_rows),
    )

    return normalized_path


# ============================================================
# Main ingestion
# ============================================================


def run_ingestion(
    contract_path: str | Path = "contracts/data_contract.yaml",
    output_root: str | Path = "local_data/phase1",
) -> dict[str, str]:

    contract = load_contract(contract_path)

    output_root = Path(output_root).resolve()

    api_paths = get_api_paths(contract)
    validate_api_window(contract, api_paths)

    logger.info("Starting API ingestion.")
    logger.info("Output root: %s", output_root)

    fx_output = fetch_fx(
        contract,
        output_root,
    )

    weather_output = fetch_weather(
        contract,
        output_root,
    )

    result = {
        "exchange_rates": str(fx_output),
        "weather_daily": str(weather_output),
    }

    logger.info("API ingestion completed.")

    return result


def main() -> None:

    parser = argparse.ArgumentParser(
        description="Phase 1 historical API ingestion."
    )

    parser.add_argument(
        "--contract",
        default="contracts/data_contract.yaml",
    )

    parser.add_argument(
        "--output-root",
        default="local_data/phase1",
    )

    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    run_ingestion(
        contract_path=args.contract,
        output_root=args.output_root,
    )


if __name__ == "__main__":
    main()
