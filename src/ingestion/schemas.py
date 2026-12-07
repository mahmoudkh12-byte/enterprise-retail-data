"""Schema contracts and field definitions for Phase 1 ingestion."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any

# (column_name, type_label, nullable)
FieldSpec = tuple[str, str, bool]

CONTRACT_SCHEMA_SPECS: dict[str, tuple[FieldSpec, ...]] = {
    "customers": (
        ("customer_id", "string", False),
        ("registration_date", "date", True),
        ("date_of_birth", "date", True),
    ),
    "products": (
        ("product_id", "string", False),
        ("unit_price", "decimal", True),
        ("unit_cost", "decimal", True),
    ),
    "stores": (
        ("store_id", "string", False),
        ("opening_date", "date", True),
    ),
    "pos_transactions": (
        ("transaction_id", "string", False),
        ("store_id", "string", False),
        ("quantity", "decimal", True),
        ("unit_price", "decimal", True),
        ("discount_amount", "decimal", True),
        ("line_total", "decimal", True),
    ),
}

RAW_POS_DAILY_FIELDS: tuple[FieldSpec, ...] = (
    ("transaction_id", "string", False),
    ("store_id", "string", False),
    ("business_date", "date", False),
    ("quantity", "decimal", True),
    ("unit_price", "decimal", True),
    ("discount_amount", "decimal", True),
    ("line_total", "decimal", True),
)

PROBLEMS_MANIFEST_FIELDS: tuple[FieldSpec, ...] = (
    ("problem_id", "string", False),
    ("entity", "string", False),
    ("reason", "string", True),
)


def _load_legacy_schemas() -> dict[str, Any]:
    legacy_path = Path("ingestion/schemas.py")
    if not legacy_path.exists():
        return {}
    spec = importlib.util.spec_from_file_location(
        "legacy_ingestion_schemas", legacy_path
    )
    if spec is None or spec.loader is None:
        return {}
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return {
        k: v for k, v in vars(module).items() if not k.startswith("__")
    }


LEGACY_SCHEMAS: dict[str, Any] = _load_legacy_schemas()
