"""Explicit Spark schemas for the Phase 1 raw landing sources.

The entity column definitions mirror contracts/data_contract.yaml v0.5.0.
RAW_POS_DAILY_FIELDS describes the generator's denormalized daily delivery;
the later transformation step will project it into the two POS contract entities.
"""

from __future__ import annotations

from typing import Final

# (column_name, Spark SQL type, nullable). Keep this independent of PySpark so
# contract/schema tests can run in lightweight CI environments.
CONTRACT_SCHEMA_SPECS: Final[dict[str, tuple[tuple[str, str, bool], ...]]] = {
    "products": (
        ("product_id", "string", False),
        ("sku", "string", False),
        ("product_name", "string", False),
        ("description", "string", True),
        ("category", "string", False),
        ("subcategory", "string", True),
        ("brand", "string", True),
        ("unit_price", "decimal(12,2)", False),
        ("unit_cost", "decimal(12,2)", False),
        ("currency_code", "string", False),
        ("unit_of_measure", "string", False),
        ("is_active", "boolean", False),
        ("created_at", "timestamp", False),
        ("updated_at", "timestamp", False),
    ),
    "stores": (
        ("store_id", "string", False),
        ("store_code", "string", False),
        ("store_name", "string", False),
        ("store_type", "string", False),
        ("country", "string", False),
        ("city", "string", False),
        ("address", "string", True),
        ("postal_code", "string", True),
        ("phone", "string", True),
        ("email", "string", True),
        ("opening_date", "date", False),
        ("is_active", "boolean", False),
        ("created_at", "timestamp", False),
        ("updated_at", "timestamp", False),
    ),
    "customers": (
        ("customer_id", "string", False),
        ("customer_code", "string", False),
        ("first_name", "string", False),
        ("last_name", "string", False),
        ("email", "string", True),
        ("phone", "string", False),
        ("gender", "string", True),
        ("date_of_birth", "date", True),
        ("country", "string", False),
        ("city", "string", False),
        ("address", "string", True),
        ("registration_date", "date", False),
        ("is_active", "boolean", False),
        ("created_at", "timestamp", False),
        ("updated_at", "timestamp", False),
    ),
    "inventory_cdc_change_record": (
        ("product_id", "string", False),
        ("store_id", "string", False),
        ("op", "string", False),
        ("seq", "long", False),
        ("ts", "timestamp", False),
        ("quantity_on_hand", "decimal(18,3)", True),
    ),
    "pos_transactions": (
        ("transaction_id", "string", False),
        ("store_id", "string", False),
        ("customer_id", "string", True),
        ("transaction_datetime", "timestamp", False),
        ("transaction_status", "string", False),
        ("payment_method", "string", False),
    ),
    "pos_transaction_lines": (
        ("transaction_line_id", "string", False),
        ("transaction_id", "string", False),
        ("product_id", "string", False),
        ("quantity", "decimal(12,3)", False),
        ("unit_price", "decimal(12,2)", False),
        ("discount_amount", "decimal(12,2)", False),
        ("line_total", "decimal(12,2)", False),
        ("currency_code", "string", False),
    ),
}

# Exact 15-column daily POS file emitted by src/generator/generate_phase1.py.
# business_date is also encoded in the folder path; readers retain both values
# so the next quality step can detect a mismatch rather than silently choosing.
RAW_POS_DAILY_FIELDS: Final[tuple[tuple[str, str, bool], ...]] = (
    ("transaction_id", "string", False),
    ("transaction_line_id", "string", False),
    ("store_id", "string", False),
    ("business_date", "date", False),
    ("customer_id", "string", True),
    ("product_id", "string", False),
    ("quantity", "decimal(12,3)", False),
    ("unit_price", "decimal(12,2)", False),
    ("discount_amount", "decimal(12,2)", False),
    ("line_total", "decimal(12,2)", False),
    ("payment_method", "string", False),
    ("transaction_status", "string", False),
    ("cashier_id", "string", False),
    ("invoice_id", "string", True),
    ("currency_code", "string", False),
)

PROBLEMS_MANIFEST_FIELDS: Final[tuple[tuple[str, str, bool], ...]] = (
    ("problem_id", "string", False),
    ("artifact_path", "string", True),
    ("record_id", "string", False),
    ("injected_rate", "double", False),
    ("details", "string", False),
)


def _spark_data_type(type_name: str):
    """Resolve a contract type to a PySpark SQL type only when Spark is present."""
    from pyspark.sql import types as T

    normalized = type_name.lower()
    simple_types = {
        "string": T.StringType,
        "boolean": T.BooleanType,
        "date": T.DateType,
        "timestamp": T.TimestampType,
        "long": T.LongType,
        "double": T.DoubleType,
    }
    if normalized in simple_types:
        return simple_types[normalized]()
    if normalized.startswith("decimal(") and normalized.endswith(")"):
        precision, scale = (int(part.strip()) for part in normalized[8:-1].split(","))
        return T.DecimalType(precision, scale)
    raise ValueError(f"Unsupported Spark type in contract schema: {type_name}")


def build_spark_schema(
    entity: str,
    *,
    include_corrupt_record: bool = True,
):
    """Build a StructType from an approved contract entity or raw landing schema."""
    if entity == "raw_pos_daily":
        fields = RAW_POS_DAILY_FIELDS
    elif entity == "problems_manifest":
        fields = PROBLEMS_MANIFEST_FIELDS
    else:
        try:
            fields = CONTRACT_SCHEMA_SPECS[entity]
        except KeyError as exc:
            raise KeyError(f"Unknown Phase 1 schema: {entity}") from exc

    from pyspark.sql import types as T

    spark_fields = [
        T.StructField(name, _spark_data_type(type_name), nullable)
        for name, type_name, nullable in fields
    ]
    if include_corrupt_record:
        spark_fields.append(T.StructField("_corrupt_record", T.StringType(), True))
    return T.StructType(spark_fields)
