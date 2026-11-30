import tempfile
import unittest
from pathlib import Path

from src.generator.generate_phase1 import (
    build_messy_delivery,
    count_sequence_gaps,
    generate,
    pandas_replay,
    validate_contract,
)


class GeneratorContractTests(unittest.TestCase):
    def setUp(self):
        self.contract = Path("contracts/data_contract.yaml")

    def test_contract_and_city_reference(self):
        contract = validate_contract(self.contract)
        self.assertEqual(contract["contract"]["version"], "0.3.0")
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

    def test_sequence_gap_metric(self):
        events = [
            {"product_id": "P1", "store_id": "S1", "seq": 1},
            {"product_id": "P1", "store_id": "S1", "seq": 3},
            {"product_id": "P1", "store_id": "S1", "seq": 3},
            {"product_id": "P2", "store_id": "S1", "seq": 1},
        ]
        self.assertEqual(count_sequence_gaps(events), 1)

    def test_pandas_replay_ignores_same_payload_duplicate(self):
        events = [
            {"product_id": "P1", "store_id": "S1", "op": "I", "seq": 1, "quantity_on_hand": "10.000"},
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 2, "quantity_on_hand": "7.000"},
            {"product_id": "P1", "store_id": "S1", "op": "U", "seq": 2, "quantity_on_hand": "7.000"},
        ]
        result = pandas_replay(events)
        self.assertEqual(result[0]["quantity_on_hand"], "7.000")
        self.assertEqual(result[0]["last_seq"], 2)


if __name__ == "__main__":
    unittest.main()
