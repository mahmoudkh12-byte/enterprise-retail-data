from __future__ import annotations

import argparse
import csv
import json
import random
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

UTC = timezone.utc
WINDOW_START = datetime(2026, 9, 1, tzinfo=UTC)
WINDOW_END = datetime(2026, 11, 30, tzinfo=UTC)
INITIAL_TS = datetime(2026, 8, 31, 23, 59, 59, tzinfo=UTC)
CITY_COORDINATES = [
    ("Cairo", 30.0444, 31.2357),
    ("Giza", 30.0131, 31.2089),
    ("Alexandria", 31.2001, 29.9187),
    ("Shibin El Kom", 30.5588, 31.0095),
    ("Tanta", 30.7865, 31.0004),
    ("Mansoura", 31.0409, 31.3785),
    ("Port Said", 31.2653, 32.3019),
    ("Suez", 29.9668, 32.5498),
    ("Luxor", 25.6872, 32.6396),
    ("Aswan", 24.0889, 32.8998),
]
CDC_FIELDS = ["product_id", "store_id", "op", "seq", "ts", "quantity_on_hand"]


def iso_utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def validate_contract(contract_path: Path) -> dict[str, Any]:
    with contract_path.open(encoding="utf-8") as handle:
        contract = yaml.safe_load(handle)
    assert contract["contract"]["version"] == "0.3.0"
    assert contract["dataset_profile"]["phase_1"]["products"] == 500
    assert contract["dataset_profile"]["phase_1"]["stores"] == 20
    assert contract["dataset_profile"]["phase_1"]["customers"] == 10000
    cities = contract["reference_entities"]["city_coordinates"]["rows"]
    assert len(cities) == 10
    assert {row["city"] for row in cities} == {row[0] for row in CITY_COORDINATES}
    assert all(row["timezone"] == "Africa/Cairo" for row in cities)
    assert contract["dataset_profile"]["phase_1"]["window_end_exclusive"] == "2026-11-30"
    return contract


def generate_master_data(rng: random.Random) -> tuple[list[dict], list[dict], list[dict]]:
    products = []
    categories = [
        ("Beverages", "Bottled Water"),
        ("Food", "Snacks"),
        ("Personal Care", "Skin Care"),
        ("Household", "Cleaning"),
        ("Electronics", "Accessories"),
    ]
    for i in range(1, 501):
        category, subcategory = categories[(i - 1) % len(categories)]
        if i == 1:
            product_name = "Pure Water 1.5L"
            category, subcategory = "Beverages", "Bottled Water"
        else:
            product_name = f"{category.split()[0]} Product {i:03d}"
        unit_cost = round(rng.uniform(5, 900), 2)
        unit_price = round(unit_cost + rng.uniform(1, 250), 2)
        created = datetime(2025, 1, 1, tzinfo=UTC) + timedelta(days=rng.randint(0, 500))
        updated = created + timedelta(days=rng.randint(0, 100))
        products.append({
            "product_id": f"PRD{i:05d}", "sku": f"SKU-{i:05d}",
            "product_name": product_name, "description": f"Synthetic {subcategory.lower()} product",
            "category": category, "subcategory": subcategory, "brand": f"Brand {(i % 25) + 1:02d}",
            "unit_price": f"{unit_price:.2f}", "unit_cost": f"{unit_cost:.2f}",
            "currency_code": "EGP", "unit_of_measure": "unit",
            "is_active": True, "created_at": iso_utc(created), "updated_at": iso_utc(updated),
        })

    stores = []
    store_no = 1
    for city, _, _ in CITY_COORDINATES:
        for local_no in (1, 2):
            created = datetime(2024, 1, 1, tzinfo=UTC) + timedelta(days=store_no * 7)
            stores.append({
                "store_id": f"STR{store_no:03d}", "store_code": f"ST-{store_no:03d}",
                "store_name": f"{city} Branch {local_no}", "store_type": "Physical",
                "country": "Egypt", "city": city, "address": f"{local_no} Main Road, {city}",
                "postal_code": "", "phone": f"+20{1000000000 + store_no}",
                "email": f"branch{store_no:03d}@example.invalid",
                "opening_date": (date(2024, 1, 1) + timedelta(days=store_no * 7)).isoformat(),
                "is_active": True, "created_at": iso_utc(created), "updated_at": iso_utc(created),
            })
            store_no += 1

    customers = []
    first_names = ["Mona", "Omar", "Salma", "Youssef", "Nour", "Ali", "Farah", "Adam"]
    last_names = ["Hassan", "Mahmoud", "Ibrahim", "Kamal", "Mostafa", "Adel", "Samir"]
    for i in range(1, 10001):
        created_date = date(2025, 1, 1) + timedelta(days=rng.randint(0, 600))
        created = datetime.combine(created_date, time(10, 0), UTC)
        updated = created + timedelta(days=rng.randint(0, 60))
        dob = date(1970, 1, 1) + timedelta(days=rng.randint(0, 18000))
        customers.append({
            "customer_id": f"CUS{i:06d}", "customer_code": f"C-{i:06d}",
            "first_name": rng.choice(first_names), "last_name": rng.choice(last_names),
            "email": f"customer{i:06d}@example.invalid" if i % 7 else "",
            "phone": f"+20{1000000000 + i}", "gender": rng.choice(["Female", "Male", "Other"]),
            "date_of_birth": dob.isoformat(), "country": "Egypt",
            "city": rng.choice([row[0] for row in CITY_COORDINATES]),
            "address": f"Street {rng.randint(1, 200)}", "registration_date": created_date.isoformat(),
            "is_active": rng.random() > 0.04, "created_at": iso_utc(created), "updated_at": iso_utc(updated),
        })
    return products, stores, customers


def generate_inventory(rng: random.Random, products: list[dict], stores: list[dict]):
    # This dictionary is the authoritative expected state. It is updated directly
    # from each planned business transition; it is never reconstructed from CDC.
    state: dict[tuple[str, str], dict[str, Any]] = {}
    events: list[dict[str, Any]] = []
    last_ts: dict[tuple[str, str], datetime] = {}
    last_seq: dict[tuple[str, str], int] = {}

    for product in products:
        for store in stores:
            key = (product["product_id"], store["store_id"])
            quantity = round(rng.uniform(0, 250), 3)
            state[key] = {"quantity_on_hand": quantity, "is_deleted": False}
            last_seq[key] = 1
            last_ts[key] = INITIAL_TS
            events.append({
                "product_id": key[0], "store_id": key[1], "op": "I", "seq": 1,
                "ts": iso_utc(INITIAL_TS), "quantity_on_hand": f"{quantity:.3f}",
            })

            changes = rng.randint(1, 3)
            deleted_once = False
            for change_no in range(changes):
                day_offset = rng.randint(1, 89)
                event_ts = datetime(2026, 9, 1, tzinfo=UTC) + timedelta(
                    days=day_offset, hours=rng.randint(0, 23), minutes=rng.randint(0, 59)
                )
                event_ts = max(event_ts, last_ts[key] + timedelta(minutes=1))
                if event_ts >= WINDOW_END:
                    event_ts = WINDOW_END - timedelta(seconds=1)
                # A small, deterministic share of keys exercise delete/reinsert.
                if change_no == 0 and not deleted_once and rng.random() < 0.025:
                    op = "D"
                    next_state = {"quantity_on_hand": None, "is_deleted": True}
                elif deleted_once:
                    op = "I"
                    next_state = {"quantity_on_hand": round(rng.uniform(1, 220), 3), "is_deleted": False}
                    deleted_once = False
                else:
                    op = "U"
                    next_state = {"quantity_on_hand": round(rng.uniform(0, 300), 3), "is_deleted": False}

                # Deliberately allow some sequence gaps; sequence remains increasing.
                increment = 2 if rng.random() < 0.015 else 1
                seq = last_seq[key] + increment
                state[key] = next_state
                last_seq[key] = seq
                last_ts[key] = event_ts
                events.append({
                    "product_id": key[0], "store_id": key[1], "op": op, "seq": seq,
                    "ts": iso_utc(event_ts),
                    "quantity_on_hand": "" if op == "D" else f"{next_state['quantity_on_hand']:.3f}",
                })
                if op == "D":
                    deleted_once = True
                elif deleted_once is False and change_no == changes - 1:
                    pass

    truth = []
    for (product_id, store_id), value in sorted(state.items()):
        truth.append({
            "product_id": product_id, "store_id": store_id,
            "quantity_on_hand": "" if value["is_deleted"] else f"{value['quantity_on_hand']:.3f}",
            "is_deleted": value["is_deleted"], "last_seq": last_seq[(product_id, store_id)],
        })
    events.sort(key=lambda e: (e["product_id"], e["store_id"], int(e["seq"])))
    return events, truth


def build_messy_delivery(events: list[dict[str, Any]], rng: random.Random) -> list[dict[str, Any]]:
    delivered = [dict(event) for event in events]
    duplicate_count = max(1, len(events) // 100)
    for _ in range(duplicate_count):
        delivered.append(dict(rng.choice(events)))
    rng.shuffle(delivered)
    return delivered


def build_quarantine_inputs(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    # These are intentionally invalid fixtures and are never applied to state.
    first_update = next(e for e in events if int(e["seq"]) > 1 and e["op"] in ("I", "U"))
    conflict = dict(first_update)
    conflict["quantity_on_hand"] = f"{float(first_update['quantity_on_hand']) + 1:.3f}"
    regression = dict(first_update)
    regression["seq"] = int(first_update["seq"]) + 1
    regression["ts"] = iso_utc(INITIAL_TS - timedelta(seconds=1))
    return [
        {**conflict, "test_case": "conflicting_duplicate_payload"},
        {**regression, "test_case": "timestamp_regression"},
    ]


def pandas_replay(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    frame = pd.DataFrame(events)
    frame["seq"] = frame["seq"].astype("int64")
    frame = frame.sort_values(["product_id", "store_id", "seq"], kind="stable")
    frame = frame.drop_duplicates(["product_id", "store_id", "seq"], keep="first")
    latest = frame.groupby(["product_id", "store_id"], as_index=False, sort=True).tail(1)
    result = []
    for row in latest.to_dict("records"):
        deleted = row["op"] == "D"
        result.append({
            "product_id": row["product_id"], "store_id": row["store_id"],
            "quantity_on_hand": "" if deleted else f"{float(row['quantity_on_hand']):.3f}",
            "is_deleted": deleted, "last_seq": int(row["seq"]),
        })
    return sorted(result, key=lambda x: (x["product_id"], x["store_id"]))


def count_sequence_gaps(events: list[dict[str, Any]]) -> int:
    by_key: dict[tuple[str, str], set[int]] = defaultdict(set)
    for event in events:
        by_key[(event["product_id"], event["store_id"])].add(int(event["seq"]))
    return sum(max(values) - len(values) for values in by_key.values() if values)


def generate(contract_path: Path, output_dir: Path, seed: int) -> dict[str, Any]:
    contract = validate_contract(contract_path)
    rng = random.Random(seed)
    products, stores, customers = generate_master_data(rng)
    baseline, truth = generate_inventory(rng, products, stores)
    messy = build_messy_delivery(baseline, rng)
    quarantine = build_quarantine_inputs(baseline)

    replayed = pandas_replay(baseline)
    if replayed != truth:
        raise AssertionError("Pandas replay self-check does not match independently maintained ground truth.")
    messy_replayed = pandas_replay(messy)
    if messy_replayed != truth:
        raise AssertionError("Messy delivery replay does not match ground truth.")

    write_csv(output_dir / "master" / "products.csv", products, list(products[0]))
    write_csv(output_dir / "master" / "stores.csv", stores, list(stores[0]))
    write_csv(output_dir / "master" / "customers.csv", customers, list(customers[0]))
    write_csv(output_dir / "inventory" / "baseline_cdc_events.csv", baseline, CDC_FIELDS)
    write_csv(output_dir / "inventory" / "messy_cdc_events.csv", messy, CDC_FIELDS)
    write_csv(output_dir / "inventory" / "inventory_ground_truth.csv", truth,
              ["product_id", "store_id", "quantity_on_hand", "is_deleted", "last_seq"])
    write_csv(output_dir / "inventory" / "quarantined_test_events.csv", quarantine,
              CDC_FIELDS + ["test_case"])

    summary = {
        "contract_version": contract["contract"]["version"],
        "seed": seed,
        "products": len(products), "stores": len(stores), "customers": len(customers),
        "baseline_events": len(baseline), "messy_deliveries": len(messy),
        "ground_truth_keys": len(truth), "quarantine_fixtures": len(quarantine),
        "sequence_gaps": count_sequence_gaps(baseline),
        "water_named_products": sum("water" in p["product_name"].lower() for p in products),
        "stores_per_city": {city: sum(s["city"] == city for s in stores) for city, _, _ in CITY_COORDINATES},
        "baseline_matches_ground_truth": True,
        "messy_matches_ground_truth": True,
        "ground_truth_method": "direct state transitions; not reconstructed from CDC",
    }
    (output_dir / "generation_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate deterministic Phase 1 synthetic retail data.")
    parser.add_argument("--contract", type=Path, default=Path("contracts/data_contract.yaml"))
    parser.add_argument("--output-dir", type=Path, default=Path("output/phase1"))
    parser.add_argument("--seed", type=int, default=20261130)
    args = parser.parse_args()
    print(json.dumps(generate(args.contract, args.output_dir, args.seed), indent=2))


if __name__ == "__main__":
    main()
