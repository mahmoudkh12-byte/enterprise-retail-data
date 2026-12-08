"""Data quality validation helpers for Phase 1 ingestion records."""

from __future__ import annotations

import importlib
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from src.ingestion.quarantine import partition_valid_and_quarantined

_SCHEMAS = None
for _mod_name in ("src.ingestion.schemas", "ingestion.schemas"):
    try:
        _SCHEMAS = importlib.import_module(_mod_name)
        break
    except ModuleNotFoundError:
        _SCHEMAS = None

if _SCHEMAS is None:
    raise ModuleNotFoundError("Could not import schemas module")

CONTRACT_SCHEMA_SPECS = _SCHEMAS.CONTRACT_SCHEMA_SPECS
PROBLEMS_MANIFEST_FIELDS = _SCHEMAS.PROBLEMS_MANIFEST_FIELDS
RAW_POS_DAILY_FIELDS = _SCHEMAS.RAW_POS_DAILY_FIELDS


def _entity_fields(entity: str) -> tuple[tuple[str, str, bool], ...]:
    if entity == "raw_pos_daily":
        return RAW_POS_DAILY_FIELDS
    if entity == "problems_manifest":
        return PROBLEMS_MANIFEST_FIELDS
    if entity in CONTRACT_SCHEMA_SPECS:
        return CONTRACT_SCHEMA_SPECS[entity]
    raise KeyError(f"Unknown schema entity for quality checks: {entity}")


def _is_blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def _to_decimal(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError, TypeError):
        return None
    return parsed if parsed.is_finite() else None


def _is_valid_date(value: Any) -> bool:
    if isinstance(value, date) and not isinstance(value, datetime):
        return True
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        date.fromisoformat(value.strip()[:10])
        return True
    except ValueError:
        return False


def validate_record(row: dict[str, Any], entity: str) -> str | None:
    """Return None if row passes quality checks, else a reason string."""
    if not isinstance(row, dict):
        return "invalid_record_type"

    corrupt = row.get("_corrupt_record")
    if corrupt is not None and str(corrupt).strip() != "":
        return "corrupt_raw_record"

    fields = _entity_fields(entity)

    for col_name, _col_type, nullable in fields:
        if not nullable and _is_blank(row.get(col_name)):
            return f"missing_required_{col_name}"

    non_negative_cols = (
        "unit_price",
        "unit_cost",
        "quantity",
        "discount_amount",
        "line_total",
    )
    for col_name in non_negative_cols:
        if col_name in row and not _is_blank(row.get(col_name)):
            num = _to_decimal(row.get(col_name))
            if num is None:
                return f"invalid_numeric_{col_name}"
            if num < 0:
                return f"negative_{col_name}"

    date_cols = (
        "opening_date",
        "date_of_birth",
        "registration_date",
        "business_date",
    )
    for date_col in date_cols:
        if date_col in row and not _is_blank(row.get(date_col)):
            if not _is_valid_date(row.get(date_col)):
                return f"invalid_date_{date_col}"

    if entity == "raw_pos_daily":
        biz_date = row.get("business_date")
        part_date = row.get("_partition_business_date")
        if not _is_blank(biz_date) and not _is_blank(part_date):
            if str(biz_date).strip() != str(part_date).strip():
                return "business_date_partition_mismatch"

    return None


def check_quality_rows(
    rows: list[dict[str, Any]],
    entity: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Partition rows into valid rows and quarantined rows for entity."""
    return partition_valid_and_quarantined(
        rows=rows,
        validator_fn=lambda r: validate_record(r, entity),
        entity=entity,
    )
