"""Tests for explicit Phase 1 schemas and immutable Raw readers."""

from __future__ import annotations

import unittest
from unittest.mock import patch

from ingestion import readers
from ingestion.schemas import (
    CONTRACT_SCHEMA_SPECS,
    PROBLEMS_MANIFEST_FIELDS,
    RAW_POS_DAILY_FIELDS,
    build_spark_schema,
)


class SchemaDefinitionTests(unittest.TestCase):
    def test_contract_entity_field_order_and_types(self):
        self.assertEqual(
            [name for name, _, _ in CONTRACT_SCHEMA_SPECS["customers"]],
            [
                "customer_id", "customer_code", "first_name", "last_name", "email",
                "phone", "gender", "date_of_birth", "country", "city", "address",
                "registration_date", "is_active", "created_at", "updated_at",
            ],
        )
        self.assertEqual(
            dict((name, (kind, nullable)) for name, kind, nullable in
                 CONTRACT_SCHEMA_SPECS["inventory_cdc_change_record"])["quantity_on_hand"],
            ("decimal(18,3)", True),
        )
        self.assertEqual(
            [name for name, _, _ in CONTRACT_SCHEMA_SPECS["pos_transaction_lines"]],
            [
                "transaction_line_id", "transaction_id", "product_id", "quantity",
                "unit_price", "discount_amount", "line_total", "currency_code",
            ],
        )

    def test_raw_pos_schema_matches_daily_generator_columns(self):
        self.assertEqual(len(RAW_POS_DAILY_FIELDS), 15)
        self.assertEqual(
            [name for name, _, _ in RAW_POS_DAILY_FIELDS],
            [
                "transaction_id", "transaction_line_id", "store_id", "business_date",
                "customer_id", "product_id", "quantity", "unit_price",
                "discount_amount", "line_total", "payment_method",
                "transaction_status", "cashier_id", "invoice_id", "currency_code",
            ],
        )
        self.assertEqual(RAW_POS_DAILY_FIELDS[3], ("business_date", "date", False))

    def test_manifest_schema_is_explicit(self):
        self.assertEqual(
            [name for name, _, _ in PROBLEMS_MANIFEST_FIELDS],
            ["problem_id", "artifact_path", "record_id", "injected_rate", "details"],
        )

    def test_unknown_schema_fails_fast(self):
        with self.assertRaisesRegex(KeyError, "Unknown Phase 1 schema"):
            build_spark_schema("not_a_contract_entity")


class FakeReader:
    def __init__(self, spark):
        self.spark = spark
        self.options = {}
        self.schema_value = None
        self.format_value = None

    def format(self, value):
        self.format_value = value
        return self

    def option(self, key, value):
        self.options[key] = value
        return self

    def schema(self, value):
        self.schema_value = value
        return self

    def load(self, path):
        self.spark.calls.append({
            "format": self.format_value,
            "options": dict(self.options),
            "schema": self.schema_value,
            "path": path,
        })
        return {"loaded_path": path, "options": dict(self.options)}


class FakeSpark:
    def __init__(self):
        self.calls = []
        
    @property
    def read(self):
        return FakeReader(self)


class RawReaderTests(unittest.TestCase):
    def setUp(self):
        self.spark = FakeSpark()

    @patch("ingestion.readers.build_spark_schema", side_effect=lambda name: f"schema:{name}")
    def test_master_sources_use_explicit_schemas_and_expected_paths(self, _schema):
        result = readers.read_master_sources(self.spark, "abfss://raw@account.dfs.core.windows.net/raw/")

        self.assertEqual(set(result), {"customers", "products", "stores"})
        self.assertEqual(
            {call["path"] for call in self.spark.calls},
            {
                "abfss://raw@account.dfs.core.windows.net/raw/erp/master/customers.csv",
                "abfss://raw@account.dfs.core.windows.net/raw/erp/master/products.csv",
                "abfss://raw@account.dfs.core.windows.net/raw/erp/master/stores.csv",
            },
        )
        for call in self.spark.calls:
            self.assertEqual(call["format"], "csv")
            self.assertEqual(call["options"]["header"], "true")
            self.assertEqual(call["options"]["mode"], "PERMISSIVE")
            self.assertEqual(call["options"]["columnNameOfCorruptRecord"], "_corrupt_record")
            self.assertFalse(call["options"].get("inferSchema", "false") == "true")
            self.assertTrue(call["schema"].startswith("schema:"))

    @patch("ingestion.readers.build_spark_schema", side_effect=lambda name: f"schema:{name}")
    def test_inventory_reads_baseline_and_messy_without_applying_state(self, _schema):
        result = readers.read_inventory_sources(self.spark, "/raw")

        self.assertEqual(set(result), {"baseline", "messy"})
        self.assertEqual(
            [call["path"] for call in self.spark.calls],
            [
                "/raw/erp/inventory/baseline_cdc_events.csv",
                "/raw/erp/inventory/messy_cdc_events.csv",
            ],
        )
        self.assertTrue(all(call["schema"] == "schema:inventory_cdc_change_record"
                            for call in self.spark.calls))

    @patch("ingestion.readers._attach_pos_partition_columns", side_effect=lambda frame: frame)
    @patch("ingestion.readers.build_spark_schema", side_effect=lambda name: f"schema:{name}")
    def test_pos_reader_uses_recursive_csv_scan_and_preserves_partition_path(
        self, _schema, _attach
    ):
        result = readers.read_pos_daily(self.spark, "/raw")

        self.assertEqual(result["loaded_path"], "/raw/pos/daily")
        call = self.spark.calls[0]
        self.assertEqual(call["schema"], "schema:raw_pos_daily")
        self.assertEqual(call["options"]["recursiveFileLookup"], "true")
        self.assertEqual(call["options"]["pathGlobFilter"], "*.csv")
        self.assertNotIn("inferSchema", call["options"])

    @patch("ingestion.readers.build_spark_schema", side_effect=lambda name: f"schema:{name}")
    def test_metadata_reads_manifest_schema_and_json_as_text(self, _schema):
        result = readers.read_metadata_sources(self.spark, "/raw")

        self.assertEqual(set(result), {"problems_manifest", "generation_summary_text"})
        self.assertEqual(self.spark.calls[0]["path"], "/raw/meta/problems_manifest.csv")
        self.assertEqual(self.spark.calls[0]["schema"], "schema:problems_manifest")
        self.assertEqual(self.spark.calls[1]["format"], "text")
        self.assertEqual(self.spark.calls[1]["path"], "/raw/meta/generation_summary.json")
        self.assertIsNone(self.spark.calls[1]["schema"])

    @patch("ingestion.readers.read_master_sources", return_value={"master": "ok"})
    @patch("ingestion.readers.read_inventory_sources", return_value={"inventory": "ok"})
    @patch("ingestion.readers.read_pos_daily", return_value="pos")
    @patch("ingestion.readers.read_metadata_sources", return_value={"metadata": "ok"})
    def test_read_phase1_raw_composes_only_the_supplied_source_families(
        self, _metadata, _pos, _inventory, _master
    ):
        result = readers.read_phase1_raw(self.spark, "/raw")
        self.assertEqual(
            set(result),
            {"master", "inventory", "pos_daily", "metadata"},
        )


if __name__ == "__main__":
    unittest.main()
