from __future__ import annotations

import argparse
import json
import random
from pathlib import Path

import yaml

from src.generator.generate_phase1 import generate_master_data, write_csv


def generate_sample(contract_path: Path, output_dir: Path, seed: int,
                    products_count: int = 5, stores_per_city: int = 1,
                    customers_count: int = 5) -> dict:
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    if contract["contract"]["version"] != "0.4.0":
        raise ValueError("Sample generation requires contract version 0.4.0")
    cities = contract["reference_entities"]["city_coordinates"]["rows"]
    products, stores, customers = generate_master_data(
        random.Random(seed), cities, products_count, customers_count, stores_per_city
    )
    erp = output_dir / "erp"
    write_csv(erp / "products.csv", products, list(products[0]))
    write_csv(erp / "stores.csv", stores, list(stores[0]))
    write_csv(erp / "customers.csv", customers, list(customers[0]))
    summary = {
        "contract_version": "0.4.0",
        "sample_mode": True,
        "seed": seed,
        "counts": {"products": len(products), "stores": len(stores), "customers": len(customers)},
        "note": "ERP master sample generated synthetically. FX and Weather files are static fixtures, not API responses."
    }
    (output_dir / "generation_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate a small deterministic Phase 1 ERP sample.")
    parser.add_argument("--contract", type=Path, default=Path("contracts/data_contract.yaml"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/sample"))
    parser.add_argument("--seed", type=int, default=20261204)
    parser.add_argument("--products", type=int, default=5)
    parser.add_argument("--stores-per-city", type=int, default=1)
    parser.add_argument("--customers", type=int, default=5)
    args = parser.parse_args()
    print(json.dumps(generate_sample(args.contract, args.output_dir, args.seed,
                                     args.products, args.stores_per_city, args.customers), indent=2))


if __name__ == "__main__":
    main()
