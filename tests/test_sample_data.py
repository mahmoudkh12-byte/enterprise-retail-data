import csv
import json
from pathlib import Path

import jsonschema
import yaml

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample"
CONTRACT = yaml.safe_load((ROOT / "contracts" / "data_contract.yaml").read_text(encoding="utf-8"))


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def assert_columns_match_contract(rows, entity_name):
    expected = [column["name"] for column in CONTRACT["source_entities"][entity_name]["columns"]]
    assert rows
    assert list(rows[0]) == expected
    for row in rows:
        for column in CONTRACT["source_entities"][entity_name]["columns"]:
            value = row[column["name"]]
            if not column.get("nullable", False):
                assert value != "", f"{entity_name}.{column['name']} cannot be empty"


def test_erp_sample_files_match_canonical_contract():
    for filename, entity in (("products.csv", "products"), ("stores.csv", "stores"), ("customers.csv", "customers")):
        rows = read_csv(SAMPLE / "erp" / filename)
        assert_columns_match_contract(rows, entity)
        primary_key = CONTRACT["source_entities"][entity]["primary_key"][0]
        keys = [row[primary_key] for row in rows]
        assert len(keys) == len(set(keys))
    products = read_csv(SAMPLE / "erp" / "products.csv")
    stores = read_csv(SAMPLE / "erp" / "stores.csv")
    customers = read_csv(SAMPLE / "erp" / "customers.csv")
    assert len(products) == 5
    assert len(stores) == 10
    assert len(customers) == 5
    assert {row["currency_code"] for row in products} == {"EGP"}
    assert {row["store_type"] for row in stores} == {"Physical"}


def test_checked_in_sample_csv_files_have_no_utf8_bom():
    for path in SAMPLE.rglob("*.csv"):
        assert path.read_bytes()[:3] != b"\\xef\\xbb\\xbf", path


def test_pos_files_match_contract_and_include_five_delivery_cases():
    headers = read_csv(SAMPLE / "pos" / "pos_transactions.csv")
    lines = read_csv(SAMPLE / "pos" / "pos_transaction_lines.csv")
    cases = read_csv(SAMPLE / "pos" / "pos_fixture_cases.csv")
    assert_columns_match_contract(headers, "pos_transactions")
    assert_columns_match_contract(lines, "pos_transaction_lines")
    assert {row["case_type"] for row in cases} == {
        "exact_duplicate", "late_delivery", "conflicting_duplicate", "unknown_product", "invalid_total"
    }
    repeated_lines = [row for row in lines if row["transaction_line_id"] == "POS-LINE-004"]
    assert len(repeated_lines) == 2 and repeated_lines[0] == repeated_lines[1]
    conflicting_headers = [row for row in headers if row["transaction_id"] == "POS-TXN-004"]
    assert len(conflicting_headers) == 2
    assert conflicting_headers[0] != conflicting_headers[1]
    unknown_product_lines = [row for row in lines if row["product_id"] == "PRD-UNKNOWN"]
    assert len(unknown_product_lines) == 1
    metadata = read_csv(SAMPLE / "pos" / "pos_ingestion_metadata.csv")
    assert any(row["delivery_note"] == "late_file_delivery_fixture" for row in metadata)

    invalid_total_case = next(row for row in cases if row["case_type"] == "invalid_total")
    invalid_total_rows = [
        row for row in lines
        if row["transaction_line_id"] == invalid_total_case["business_key"]
    ]
    assert len(invalid_total_rows) == 1
    invalid_row = invalid_total_rows[0]
    calculated_total = round(
        float(invalid_row["quantity"]) * float(invalid_row["unit_price"])
        - float(invalid_row["discount_amount"]), 2
    )
    assert round(float(invalid_row["line_total"]), 2) != calculated_total

    # Exercise the fixture's validation/quarantine rule: only mismatched totals
    # are isolated; all other lines remain accepted.
    accepted_line_ids = []
    quarantined = {}
    for row in lines:
        expected = round(
            float(row["quantity"]) * float(row["unit_price"])
            - float(row["discount_amount"]), 2
        )
        actual = round(float(row["line_total"]), 2)
        if actual != expected:
            quarantined[row["transaction_line_id"]] = "invalid_total"
        else:
            accepted_line_ids.append(row["transaction_line_id"])
        assert row["currency_code"] == "EGP"

    assert quarantined == {
        invalid_total_case["business_key"]: "invalid_total"
    }
    assert invalid_total_case["expected_handling"] == "quarantine_invalid_total"
    assert invalid_total_case["business_key"] not in accepted_line_ids


def test_clickstream_complete_order_cycle_and_json_schema():
    schema = json.loads((ROOT / "contracts" / "schemas" / "clickstream_event.schema.json").read_text(encoding="utf-8"))
    validator = jsonschema.Draft202012Validator(schema, format_checker=jsonschema.FormatChecker())
    events = [
        json.loads(line)
        for line in (SAMPLE / "clickstream" / "clickstream_events.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(events) == 7
    assert len({event["event_id"] for event in events}) == len(events)
    assert all(event.get("order_id") for event in events)
    # Validate each complete event against the checked-in canonical JSON Schema.
    errors = {
        event["event_id"]: list(validator.iter_errors(event))
        for event in events
    }
    assert all(not event_errors for event_errors in errors.values()), errors
    status_events = [event for event in events if event["event_type"] == "order_status_changed"]
    assert [event["status"] for event in status_events] == ["confirmed", "shipped", "delivered"]
    assert [event["event_sequence"] for event in status_events] == [1, 2, 3]
    purchase = next(event for event in events if event["event_type"] == "purchase")
    assert purchase["order_id"] == "ORD-001"
    assert round(purchase["quantity"] * purchase["unit_price"] - purchase["discount_amount"], 2) == purchase["line_total"]


def test_fx_and_weather_are_explicit_static_fixtures_and_contract_shaped():
    fx = read_csv(SAMPLE / "fx" / "fx_rates_fixture.csv")
    weather = read_csv(SAMPLE / "weather" / "weather_observations_fixture.csv")
    assert_columns_match_contract(fx, "fx_rates")
    assert_columns_match_contract(weather, "weather_observations")
    assert all(row["source_name"] == "STATIC_FIXTURE_NOT_API" for row in fx + weather)
    assert {row["base_currency_code"] for row in fx} == {"EGP"}
    assert {row["target_currency_code"] for row in fx} == {"USD"}
    approved_cities = {row["city"] for row in CONTRACT["reference_entities"]["city_coordinates"]["rows"]}
    assert {row["city"] for row in weather} <= approved_cities


def test_sample_generator_defaults_to_small_profile():
    from src.generator.generate_sample import generate_sample
    import tempfile

    with tempfile.TemporaryDirectory() as directory:
        summary = generate_sample(ROOT / "contracts" / "data_contract.yaml", Path(directory), 20261204)
        assert summary["sample_mode"] is True
        assert summary["contract_version"] == "0.5.0"
        assert summary["counts"] == {"products": 5, "stores": 10, "customers": 5}
        assert (Path(directory) / "erp" / "products.csv").exists()
        assert (Path(directory) / "erp" / "products.csv").read_bytes()[:3] != b"\\xef\\xbb\\xbf"

def test_clickstream_schema_rejects_bad_timestamp_sequence_and_unknown_fields():
    schema = json.loads((ROOT / "contracts" / "schemas" / "clickstream_event.schema.json").read_text(encoding="utf-8"))
    format_checker = jsonschema.FormatChecker()

    def valid_datetime(value):
        from datetime import datetime

        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return False
        return parsed.tzinfo is not None

    format_checker.checks("date-time")(valid_datetime)
    validator = jsonschema.Draft202012Validator(
        schema,
        format_checker=format_checker,
    )
    event = json.loads(
        (SAMPLE / "clickstream" / "clickstream_events.jsonl").read_text(encoding="utf-8").splitlines()[0]
    )

    bad_timestamp = {**event, "event_timestamp": "not-a-timestamp"}
    assert list(validator.iter_errors(bad_timestamp))

    bad_sequence = {**event, "event_sequence": "first"}
    assert list(validator.iter_errors(bad_sequence))

    unknown_field = {**event, "uncontracted_field": "not-allowed"}
    assert list(validator.iter_errors(unknown_field))
