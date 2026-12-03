import json
import pathlib

import yaml
from jsonschema import Draft202012Validator


ROOT = pathlib.Path(__file__).resolve().parents[1]
CONTRACT_PATH = ROOT / "contracts" / "data_contract.template.yaml"
CLICKSTREAM_SCHEMA_PATH = ROOT / "contracts" / "schemas" / "clickstream_event.schema.json"


def load_contract():
    with CONTRACT_PATH.open(encoding="utf-8") as contract_file:
        return yaml.safe_load(contract_file)


def load_clickstream_schema():
    with CLICKSTREAM_SCHEMA_PATH.open(encoding="utf-8") as schema_file:
        return json.load(schema_file)


def test_contract_yaml_is_a_mapping_with_required_sections():
    contract = load_contract()

    assert isinstance(contract, dict)
    assert {"contract", "ownership", "sources", "tables"} <= contract.keys()


def test_contract_metadata_and_conventions_are_defined():
    contract = load_contract()
    metadata = contract["contract"]

    assert metadata["name"] == "enterprise_retail_data_platform"
    assert metadata["version"]
    assert metadata["status"] in {"draft", "approved"}
    assert metadata["conventions"]["naming"] == "snake_case"
    assert metadata["conventions"]["timestamp_timezone"] == "UTC"


def test_each_source_has_a_name_and_ingestion_pattern():
    contract = load_contract()

    assert isinstance(contract["sources"], list)
    assert contract["sources"]

    for source in contract["sources"]:
        assert source["name"]
        assert source["ingestion_pattern"]
        assert source["status"]


def test_expected_phase_one_sources_are_present():
    contract = load_contract()
    source_names = {source["name"] for source in contract["sources"]}

    assert {
        "erp_master",
        "erp_cdc",
        "pos",
        "fx_api",
        "weather_api",
        "online_events",
    } <= source_names


def test_order_status_changed_requires_non_empty_order_id():
    validator = Draft202012Validator(load_clickstream_schema())

    valid_event = {
        "event_id": "EVT-002",
        "event_type": "order_status_changed",
        "order_id": "ORD-001",
    }
    missing_order_id = {
        "event_id": "EVT-003",
        "event_type": "order_status_changed",
    }
    empty_order_id = {
        "event_id": "EVT-004",
        "event_type": "order_status_changed",
        "order_id": "",
    }
    unrelated_event = {
        "event_id": "EVT-005",
        "event_type": "page_view",
    }

    assert validator.is_valid(valid_event)
    assert not validator.is_valid(missing_order_id)
    assert not validator.is_valid(empty_order_id)
    assert validator.is_valid(unrelated_event)
