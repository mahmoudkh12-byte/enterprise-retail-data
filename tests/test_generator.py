import csv
import random
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from src.generator.generate_phase1 import (
    build_cdc_test_scenarios,
    build_messy_delivery,
    count_sequence_gaps,
    generate,
    pandas_replay,
    validate_contract,
)


def normalize_mobile(phone):
    digits = "".join(character for character in phone if character.isdigit())
    if digits.startswith("0020"):
        return digits[4:]
    if digits.startswith("20"):
        return digits[2:]
    if digits.startswith("0"):
        return digits[1:]
    return digits


def normalize_name(first_name, last_name):
    return " ".join(f"{first_name} {last_name}".casefold().split())


class GeneratorContractTests(unittest.TestCase):
    def setUp(self):
        self.contract = Path("contracts/data_contract.yaml")

    def test_contract_and_city_reference(self):
        contract = validate_contract(self.contract)
        self.assertEqual(contract["contract"]["version"], "0.5.0")
        self.assertEqual(contract["contract"]["status"], "approved")
        self.assertEqual(len(contract['reference_entities']['city_coordinates']['rows']), 10)

    def test_generation_is_deterministic_and_reconciles(self):
        with tempfile.TemporaryDirectory() as temp:
            summary = generate(self.contract, Path(temp), 42)
            self.assertEqual(summary["products"], 500)
            self.assertEqual(summary["stores"], 20)
            self.assertEqual(summary["customers"], 10000)
            self.assertEqual(summary["ground_truth_keys"], 10000)
            self.assertTrue(summary["baseline_matches_ground_truth"])
            self.assertTrue(summary["messy_matches_ground_truth"])
            self.assertGreaterEqual(summary["water_named_products"], 1)
            self.assertTrue(all(count == 2 for count in summary["stores_per_city"].values()))

    def test_generated_master_data_matches_customer_and_store_contract(self):
        contract = validate_contract(self.contract)
        customer_columns = {
            column["name"]
            for column in contract["source_entities"]["customers"]["columns"]
        }
        store_columns = {
            column["name"]
            for column in contract["source_entities"]["stores"]["columns"]
        }
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp)
            generate(self.contract, output, 20261130)
            with (output / "master" / "customers.csv").open(
                encoding="utf-8", newline=""
            ) as file:
                customer_reader = csv.DictReader(file)
                customer_headers = set(customer_reader.fieldnames or [])
                customer_rows = list(customer_reader)
            with (output / "master" / "stores.csv").open(
                encoding="utf-8-sig", newline=""
            ) as file:
                store_reader = csv.DictReader(file)
                store_headers = set(store_reader.fieldnames or [])
                store_rows = list(store_reader)
            self.assertEqual(customer_headers, customer_columns)
            self.assertEqual(store_headers, store_columns)
            self.assertTrue(store_rows)
            self.assertEqual({row["store_type"] for row in store_rows}, {"Physical"})

            # Every generated CSV is UTF-8 without a BOM.
            for csv_path in output.rglob("*.csv"):
                with csv_path.open("rb") as csv_file:
                    self.assertNotEqual(csv_file.read(3), b"\xef\xbb\xbf", csv_path)

            products = list(csv.DictReader((output / "master" / "products.csv").open(encoding="utf-8", newline="")))
            beverage_prices = [float(row["unit_price"]) for row in products if row["category"] == "Beverages"]
            self.assertTrue(beverage_prices)
            self.assertLessEqual(max(beverage_prices), 60.0)

            candidates = list(csv.DictReader(
                (output / "master" / "customer_duplicate_candidates.csv").open(encoding="utf-8", newline="")
            ))
            customers_by_id = {row["customer_id"]: row for row in customer_rows}
            self.assertEqual(len(candidates), 10)
            self.assertEqual(len(customers_by_id), len(customer_rows))
            self.assertEqual(len(customer_rows), 10010)
            self.assertNotIn("email", candidates[0])
            self.assertEqual(
                {row["match_type"] for row in candidates},
                {"true_duplicate_to_merge", "shared_phone_not_duplicate"},
            )
            self.assertEqual(sum(row["match_type"] == "true_duplicate_to_merge" for row in candidates), 5)
            self.assertEqual(sum(row["match_type"] == "shared_phone_not_duplicate" for row in candidates), 5)

            for candidate in candidates:
                original = customers_by_id[candidate["customer_id"]]
                possible_match = customers_by_id[candidate["candidate_customer_id"]]
                self.assertEqual(
                    normalize_mobile(candidate["phone_national"]),
                    normalize_mobile(candidate["phone_plus20"]),
                )
                self.assertEqual(
                    normalize_mobile(candidate["phone_plus20"]),
                    normalize_mobile(candidate["phone_0020"]),
                )
                self.assertEqual(
                    normalize_mobile(original["phone"]),
                    normalize_mobile(possible_match["phone"]),
                )
                self.assertEqual(
                    normalize_mobile(candidate["normalized_phone"]),
                    normalize_mobile(original["phone"]),
                )

                original_name = normalize_name(original["first_name"], original["last_name"])
                possible_name = normalize_name(
                    possible_match["first_name"], possible_match["last_name"]
                )
                if candidate["match_type"] == "true_duplicate_to_merge":
                    self.assertEqual(original_name, possible_name)
                    self.assertNotEqual(original["email"], possible_match["email"])
                    self.assertEqual(candidate["expected_action"], "merge_duplicate_customer")
                else:
                    self.assertNotEqual(original_name, possible_name)
                    self.assertEqual(original["email"], possible_match["email"])
                    self.assertEqual(
                        candidate["expected_action"],
                        "keep_both_and_tag_shared_phone_not_duplicate",
                    )

            manifest = list(csv.DictReader(
                (output / "problems_manifest.csv").open(encoding="utf-8", newline="")
            ))
            customer_match_manifest = [
                row for row in manifest
                if row["problem_id"] in {
                    "true_duplicate_to_merge",
                    "shared_phone_not_duplicate",
                }
            ]
            self.assertEqual(len(customer_match_manifest), len(candidates))
            self.assertEqual(
                {row["problem_id"] for row in customer_match_manifest},
                {"true_duplicate_to_merge", "shared_phone_not_duplicate"},
            )
            self.assertTrue(
                all(row["artifact_path"] == "master/customers.csv" for row in customer_match_manifest)
            )
            manifest_by_id = {row["record_id"]: row for row in customer_match_manifest}
            for candidate in candidates:
                self.assertEqual(
                    manifest_by_id[candidate["candidate_customer_id"]]["problem_id"],
                    candidate["match_type"],
                )

    def test_same_seed_produces_identical_outputs(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            first = root / "first"
            second = root / "second"
            generate(self.contract, first, 77)
            generate(self.contract, second, 77)
            relative_files = [
                "master/products.csv", "master/stores.csv", "master/customers.csv",
                "inventory/baseline_cdc_events.csv", "inventory/messy_cdc_events.csv",
                "inventory/inventory_ground_truth.csv",
                "inventory/quarantined_test_events.csv",
                "inventory/inventory_cdc_test_scenarios.csv",
                "master/customer_duplicate_candidates.csv", "problems_manifest.csv",
                "generation_summary.json",
                "derived/fact_inventory_snapshot.csv",
            ]
            for relative in relative_files:
                self.assertEqual((first / relative).read_bytes(), (second / relative).read_bytes())

    def test_inventory_snapshot_enrichment_matches_contract_rules(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp)
            summary = generate(self.contract, output, 20261130)
            snapshots = pd.read_csv(
                output / "derived" / "fact_inventory_snapshot.csv"
            )
            products = pd.read_csv(
                output / "master" / "products.csv"
            )

            self.assertEqual(snapshots["snapshot_date"].nunique(), 13)
            self.assertLessEqual(len(snapshots), 130000)
            self.assertTrue((snapshots["quantity_reserved"] >= 0).all())
            self.assertTrue(
                (snapshots["quantity_reserved"] <= snapshots["quantity_on_hand"]).all()
            )
            self.assertTrue((snapshots["reorder_level"] >= 0).all())
            self.assertTrue(
                (snapshots.groupby("product_id")["reorder_level"].nunique() == 1).all()
            )
            expected_cost = products.set_index("product_id")["unit_cost"]
            actual_cost = snapshots["product_id"].map(expected_cost)
            self.assertTrue((actual_cost == snapshots["unit_cost"]).all())
            self.assertEqual(summary["inventory_snapshot_rows"], len(snapshots))
            self.assertEqual(summary["inventory_snapshot_expected_rows_assumption"], 130000)

    def test_pandas_replay_rejects_conflicts_and_timestamp_regressions(self):
        conflicting = [
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 2,
             "ts": "2026-09-02T00:00:00Z", "quantity_on_hand": "7.000"},
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 2,
             "ts": "2026-09-02T00:00:00Z", "quantity_on_hand": "8.000"},
        ]
        with self.assertRaises(ValueError):
            pandas_replay(conflicting)

        regressing = [
            {"product_id": "P1", "store_id": "S1", "op": "I", "seq": 1,
             "ts": "2026-09-02T00:00:00Z", "quantity_on_hand": "10.000"},
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 2,
             "ts": "2026-09-01T00:00:00Z", "quantity_on_hand": "7.000"},
        ]
        with self.assertRaises(ValueError):
            pandas_replay(regressing)

    def test_sequence_gap_metric(self):
        events = [
            {"product_id": "P1", "store_id": "S1", "seq": 1},
            {"product_id": "P1", "store_id": "S1", "seq": 3},
            {"product_id": "P1", "store_id": "S1", "seq": 3},
            {"product_id": "P2", "store_id": "S1", "seq": 1},
        ]
        self.assertEqual(count_sequence_gaps(events), 1)

    def test_explicit_cdc_edge_cases_are_injected(self):
        scenarios = build_cdc_test_scenarios()
        late = [row for row in scenarios if row["scenario_id"] == "late_update_after_delete"]
        self.assertEqual([row["op"] for row in late], ["D", "U"])
        self.assertEqual([row["seq"] for row in late], [110, 105])
        self.assertEqual({row["scenario_id"] for row in scenarios}, {
            "late_update_after_delete", "duplicate_replay", "conflicting_duplicate",
            "timestamp_regression", "reinsert_after_delete", "mid_window_introduction",
        })

    def test_messy_delivery_places_first_insert_after_later_events(self):
        events = [
            {"product_id": "P1", "store_id": "S1", "op": "I", "seq": 1, "quantity_on_hand": "10.000"},
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 2, "quantity_on_hand": "8.000"},
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 3, "quantity_on_hand": "7.000"},
            {"product_id": "P2", "store_id": "S1", "op": "I", "seq": 1, "quantity_on_hand": "5.000"},
        ]

        delivered = build_messy_delivery(events, random.Random(7))

        late_insert_positions = [
            index for index, event in enumerate(delivered)
            if event["product_id"] == "P1" and event["store_id"] == "S1" and event["seq"] == 1
        ]
        later_event_positions = [
            index for index, event in enumerate(delivered)
            if event["product_id"] == "P1" and event["store_id"] == "S1" and event["seq"] > 1
        ]

        self.assertEqual(len(late_insert_positions), 1)
        self.assertEqual(late_insert_positions[0], len(delivered) - 1)
        self.assertTrue(later_event_positions)
        self.assertLess(min(later_event_positions), late_insert_positions[0])

    def test_pandas_replay_ignores_same_payload_duplicate(self):
        events = [
            {"product_id": "P1", "store_id": "S1", "op": "I", "seq": 1,
             "ts": "2026-09-01T00:00:00Z", "quantity_on_hand": "10.000"},
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 2,
             "ts": "2026-09-02T00:00:00Z", "quantity_on_hand": "7.000"},
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 2,
             "ts": "2026-09-02T00:00:00Z", "quantity_on_hand": "7.000"},
        ]
        result = pandas_replay(events)
        self.assertEqual(result[0]["quantity_on_hand"], "7.000")
        self.assertEqual(result[0]["last_seq"], 2)

if __name__ == "__main__":
    unittest.main()
