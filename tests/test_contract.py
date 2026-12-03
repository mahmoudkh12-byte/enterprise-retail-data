from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]
CONTRACT_PATH = ROOT / "contracts" / "data_contract.template.yaml"


def load_contract():
    with CONTRACT_PATH.open(encoding="utf-8") as contract_file:
        return yaml.safe_load(contract_file)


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
