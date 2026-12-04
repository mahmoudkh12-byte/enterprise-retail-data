import json
import pathlib

import jsonschema
import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
CONTRACT_PATH = ROOT / "contracts" / "data_contract.yaml"
CLICKSTREAM_SCHEMA_PATH = ROOT / "contracts" / "schemas" / "clickstream_event.schema.json"


def load_contract():
    with CONTRACT_PATH.open(encoding="utf-8") as contract_file:
        return yaml.safe_load(contract_file)


def load_clickstream_schema():
    with CLICKSTREAM_SCHEMA_PATH.open(encoding="utf-8") as schema_file:
        return json.load(schema_file)


def test_canonical_contract_yaml_is_a_mapping_with_required_sections():
    contract = load_contract()
    assert isinstance(contract, dict)
    assert {"contract", "ownership", "sources", "source_entities"} <= contract.keys()


def test_canonical_contract_is_phase_one_v040():
    contract = load_contract()
    assert contract["contract"]["name"] == "enterprise_retail_data_platform"
    assert contract["contract"]["version"] == "0.4.0"
    assert contract["dataset_profile"]["phase_1"]["currencies"] == ["EGP", "USD"]
    assert contract["dataset_profile"]["phase_1"]["window_start_date"] == "2026-09-01"
    assert contract["dataset_profile"]["phase_1"]["window_end_exclusive"] == "2026-11-30"


def test_each_canonical_source_has_a_name_and_ingestion_pattern():
    contract = load_contract()
    assert isinstance(contract["sources"], list)
    source_names = set()
    for source in contract["sources"]:
        assert source["name"]
        assert source["ingestion_pattern"]
        assert source["status"]
        source_names.add(source["name"])
    assert {"erp_master", "erp_cdc", "pos", "fx_api", "weather_api", "online_events"} <= source_names


def test_canonical_source_entities_define_columns_and_primary_keys():
    entities = load_contract()["source_entities"]
    for entity_name in ("products", "stores", "customers", "pos_transactions",
                        "pos_transaction_lines", "clickstream_event", "fx_rates",
                        "weather_observations"):
        entity = entities[entity_name]
        assert entity["primary_key"]
        assert entity["columns"]
        column_names = [column["name"] for column in entity["columns"]]
        assert len(column_names) == len(set(column_names))


def test_order_status_changed_requires_non_empty_order_id():
    validator = jsonschema.Draft202012Validator(load_clickstream_schema())
    base_event = {
        "event_id": "EVT-002",
        "event_type": "order_status_changed",
        "event_timestamp": "2026-09-10T08:04:00Z",
        "session_id": "SES-001",
        "customer_id": None,
        "product_id": None,
        "order_id": "ORD-001",
        "sales_channel": "Website",
        "payment_method": None,
        "order_item_id": None,
        "quantity": None,
        "unit_price": None,
        "discount_amount": None,
        "line_total": None,
        "status": "confirmed",
        "event_sequence": 1,
    }
    valid_event = dict(base_event)
    missing_order_id = {**base_event, "event_id": "EVT-003"}
    missing_order_id.pop("order_id")
    empty_order_id = {**base_event, "event_id": "EVT-004", "order_id": ""}
    unrelated_event = {
        **base_event,
        "event_id": "EVT-005",
        "event_type": "page_view",
        "status": None,
        "event_sequence": None,
    }
    assert validator.is_valid(valid_event)
    assert not validator.is_valid(missing_order_id)
    assert not validator.is_valid(empty_order_id)
    assert validator.is_valid(unrelated_event)
