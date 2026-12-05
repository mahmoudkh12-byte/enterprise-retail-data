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
CDC_FIELDS = ["product_id", "store_id", "op", "seq", "ts", "quantity_on_hand"]


def iso_utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def validate_contract(contract_path: Path) -> dict[str, Any]:
    with contract_path.open(encoding="utf-8") as handle:
        contract = yaml.safe_load(handle)
    assert contract["contract"]["version"] == "0.5.0"
    assert contract["contract"]["status"] == "approved"
    profile = contract["dataset_profile"]["phase_1"]
    assert profile["products"] == 500
    assert profile["stores"] == 20
    assert profile["customers"] == 10000
    assert profile["window_start_date"] == WINDOW_START.date().isoformat()
    assert profile["window_end_exclusive"] == WINDOW_END.date().isoformat()
    assert profile["initial_inventory_load_timestamp_utc"] == iso_utc(INITIAL_TS)
    assert profile["expected_snapshot_count"] == 13
    cities = contract["reference_entities"]["city_coordinates"]["rows"]
    assert len(cities) == 10
    assert len({row["city"] for row in cities}) == 10
    assert all(row["country"] == "Egypt" for row in cities)
    assert all(row["timezone"] == "Africa/Cairo" for row in cities)
    assert all(-90 <= float(row["latitude"]) <= 90 and -180 <= float(row["longitude"]) <= 180 for row in cities)
    assert contract["dataset_profile"]["phase_1"]["window_end_exclusive"] == "2026-11-30"
    return contract


def generate_master_data(rng: random.Random, cities: list[dict], product_count: int = 500, customers_count: int = 10000, stores_per_city: int = 2) -> tuple[list[dict], list[dict], list[dict]]:
    products = []
    categories = [
        ("Beverages", "Bottled Water"),
        ("Food", "Snacks"),
        ("Personal Care", "Skin Care"),
        ("Household", "Cleaning"),
        ("Electronics", "Accessories"),
    ]
    for i in range(1, product_count + 1):
        category, subcategory = categories[(i - 1) % len(categories)]
        if i == 1:
            product_name = "Pure Water 1.5L"
            category, subcategory = "Beverages", "Bottled Water"
        else:
            product_name = f"{category.split()[0]} Product {i:03d}"
        price_bands = {
            "Beverages": (4, 60, 0.58, 0.78),
            "Food": (8, 260, 0.62, 0.80),
            "Personal Care": (18, 850, 0.55, 0.75),
            "Household": (12, 650, 0.58, 0.78),
            "Electronics": (45, 4500, 0.72, 0.88),
        }
        retail_low, retail_high, cost_low, cost_high = price_bands[category]
        unit_price = round(rng.uniform(retail_low, retail_high), 2)
        unit_cost = round(unit_price * rng.uniform(cost_low, cost_high), 2)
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
    for city_row in cities:
        city = city_row['city']
        for local_no in range(1, stores_per_city + 1):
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
    for i in range(1, customers_count + 1):
        created_date = date(2025, 1, 1) + timedelta(days=rng.randint(0, 600))
        created = datetime.combine(created_date, time(10, 0), UTC)
        updated = created + timedelta(days=rng.randint(0, 60))
        # Weighted adult age profile, bounded to 18–75 at the 2026 generation date.
        age_bands = [(18, 24, 0.16), (25, 34, 0.28), (35, 44, 0.24),
                     (45, 54, 0.17), (55, 64, 0.10), (65, 75, 0.05)]
        draw = rng.random()
        cumulative = 0.0
        age = 18
        for age_low, age_high, share in age_bands:
            cumulative += share
            if draw <= cumulative:
                age = rng.randint(age_low, age_high)
                break
        dob = date(2026 - age, 1, 1) + timedelta(days=rng.randint(0, 243))
        customers.append({
            "customer_id": f"CUS{i:06d}", "customer_code": f"C-{i:06d}",
            "first_name": rng.choice(first_names), "last_name": rng.choice(last_names),
            "email": f"customer{i:06d}@example.invalid" if i % 7 else "",
            "phone": f"+20{1000000000 + i}", "gender": rng.choices(["Female", "Male", "Other"], weights=[49, 49, 2], k=1)[0],
            "date_of_birth": dob.isoformat(), "country": "Egypt",
            "city": rng.choice([row["city"] for row in cities]),
            "address": f"Street {rng.randint(1, 200)}", "registration_date": created_date.isoformat(),
            "is_active": rng.random() > 0.04, "created_at": iso_utc(created), "updated_at": iso_utc(updated),
        })
    return products, stores, customers


def normalize_customer_phone(phone: str) -> str:
    """Normalize Egyptian 01x, +20, and 0020 mobile formats to the same digits."""
    digits = "".join(character for character in phone if character.isdigit())
    if digits.startswith("0020"):
        return digits[4:]
    if digits.startswith("20"):
        return digits[2:]
    if digits.startswith("0"):
        return digits[1:]
    return digits


def normalize_customer_name(first_name: str, last_name: str) -> str:
    """Normalize the full name using case-folding and collapsed whitespace."""
    return " ".join(f"{first_name} {last_name}".casefold().split())


def inject_customer_phone_duplicates(customers: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Add deterministic true-duplicate and shared-phone customer test cases.

    Email is intentionally not read or used. Identity matching uses normalized
    phone plus normalized full name only.
    """
    format_names = ("national", "plus20", "0020")
    first_names = ["Mona", "Omar", "Salma", "Youssef", "Nour", "Ali", "Farah", "Adam"]
    candidates = []
    for candidate_no, customer_index in enumerate(range(0, min(200, len(customers)), 20), start=1):
        original = customers[customer_index]
        digits = "".join(character for character in original["phone"] if character.isdigit())
        if digits.startswith("20"):
            digits = digits[2:]
        if len(digits) != 10 or not digits.startswith("1"):
            raise ValueError(f"Customer {original['customer_id']} has an invalid synthetic mobile number.")

        phone_values = {
            "national": f"0{digits}",
            "plus20": f"+20{digits}",
            "0020": f"0020{digits}",
        }
        original_format = format_names[(candidate_no - 1) % len(format_names)]
        candidate_format = format_names[candidate_no % len(format_names)]
        original["phone"] = phone_values[original_format]

        candidate = dict(original)
        candidate_customer_id = f"DUP{original['customer_id']}"
        candidate["customer_id"] = candidate_customer_id
        candidate["customer_code"] = f"DUP-{original['customer_code']}"
        candidate["phone"] = phone_values[candidate_format]

        if candidate_no % 2 == 0:
            match_type = "shared_phone_not_duplicate"
            candidate_first_name = next(
                name for name in first_names
                if normalize_customer_name(name, candidate["last_name"])
                != normalize_customer_name(original["first_name"], original["last_name"])
            )
            candidate["first_name"] = candidate_first_name
            expected_action = "keep_both_and_tag_shared_phone_not_duplicate"
        else:
            match_type = "true_duplicate_to_merge"
            # Deliberately vary email: it must not prevent a phone+name match.
            candidate["email"] = f"alternate-{candidate_customer_id.lower()}@example.invalid"
            expected_action = "merge_duplicate_customer"

        customers.append(candidate)
        candidates.append({
            "match_type": match_type,
            "expected_action": expected_action,
            "customer_id": original["customer_id"],
            "candidate_customer_id": candidate_customer_id,
            "normalized_phone": normalize_customer_phone(original["phone"]),
            "original_name": f"{original['first_name']} {original['last_name']}",
            "candidate_name": f"{candidate['first_name']} {candidate['last_name']}",
            "original_phone": original["phone"],
            "candidate_phone": candidate["phone"],
            "phone_national": phone_values["national"],
            "phone_plus20": phone_values["plus20"],
            "phone_0020": phone_values["0020"],
            "original_phone_format": original_format,
            "candidate_phone_format": candidate_format,
        })
    return candidates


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
    # Remove one initial event before shuffling so its first delivery is truly late.
    late_key_event = next(e for e in events if int(e["seq"]) == 1)
    late_key = (late_key_event["product_id"], late_key_event["store_id"], int(late_key_event["seq"]))
    delivered = [
        dict(event)
        for event in events
        if (event["product_id"], event["store_id"], int(event["seq"])) != late_key
    ]

    duplicate_count = max(1, len(events) // 100)
    for _ in range(duplicate_count):
        delivered.append(dict(rng.choice(delivered)))

    rng.shuffle(delivered)
    # Append the removed initial event after the shuffled later events.
    delivered.append(dict(late_key_event))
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


def build_cdc_test_scenarios() -> list[dict[str, Any]]:
    scenarios = [
        ("late_update_after_delete", 1, "P-LATE", "S-01", "D", 110, "2026-11-02T12:00:00Z", "", "valid_late_event; deleted state must remain"),
        ("late_update_after_delete", 2, "P-LATE", "S-01", "U", 105, "2026-11-01T12:00:00Z", "15.000", "valid_late_event; rejected by seq watermark"),
        ("duplicate_replay", 1, "P-DUP", "S-02", "U", 12, "2026-11-03T10:00:00Z", "7.000", "same-payload duplicate is idempotent"),
        ("duplicate_replay", 2, "P-DUP", "S-02", "U", 12, "2026-11-03T10:00:00Z", "7.000", "same-payload duplicate is idempotent"),
        ("conflicting_duplicate", 1, "P-CONFLICT", "S-03", "U", 12, "2026-11-03T10:00:00Z", "7.000", "first payload accepted"),
        ("conflicting_duplicate", 2, "P-CONFLICT", "S-03", "U", 12, "2026-11-03T10:00:00Z", "8.000", "conflicting payload quarantined"),
        ("timestamp_regression", 1, "P-TS", "S-04", "U", 12, "2026-11-03T10:00:00Z", "7.000", "valid event"),
        ("timestamp_regression", 2, "P-TS", "S-04", "U", 13, "2026-11-02T10:00:00Z", "8.000", "timestamp regression quarantined"),
        ("reinsert_after_delete", 1, "P-REINSERT", "S-05", "D", 20, "2026-11-04T10:00:00Z", "", "delete tombstone"),
        ("reinsert_after_delete", 2, "P-REINSERT", "S-05", "I", 21, "2026-11-05T10:00:00Z", "22.000", "reinsert restores active state"),
        ("mid_window_introduction", 1, "P-NEW", "S-06", "I", 1, "2026-10-15T09:00:00Z", "0.000", "first event is I seq=1 at introduction; no earlier event"),
    ]
    return [
        {
            "scenario_id": row[0], "arrival_order": row[1],
            "product_id": row[2], "store_id": row[3], "op": row[4],
            "seq": row[5], "ts": row[6], "quantity_on_hand": row[7],
            "expected_behavior": row[8],
        }
        for row in scenarios
    ]


def pandas_replay(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    frame = pd.DataFrame(events)
    key_cols = ["product_id", "store_id", "seq"]
    payload_cols = ["op", "ts", "quantity_on_hand"]

    # Identical deliveries are idempotent; conflicting payloads are invalid.
    payload_counts = frame.groupby(key_cols, dropna=False)[payload_cols].apply(
        lambda group: len(group.drop_duplicates())
    )
    if (payload_counts > 1).any():
        raise ValueError("Conflicting payloads found for the same product-store sequence.")

    frame["seq"] = frame["seq"].astype("int64")
    frame = frame.drop_duplicates(key_cols, keep="first")
    frame["ts_parsed"] = pd.to_datetime(frame["ts"], utc=True, errors="coerce")
    if frame["ts_parsed"].isna().any():
        raise ValueError("Invalid CDC event timestamp found.")

    frame = frame.sort_values(["product_id", "store_id", "seq"], kind="stable")
    previous_ts = frame.groupby(["product_id", "store_id"])["ts_parsed"].shift()
    if (frame["ts_parsed"] < previous_ts).any():
        raise ValueError("Timestamp regression found as sequence increases.")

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




def generate_inventory_snapshots(
    events: list[dict[str, Any]],
    products: list[dict[str, Any]],
    stores: list[dict[str, Any]],
    contract: dict[str, Any],
    seed: int,
) -> list[dict[str, Any]]:
    """Build the local Gold snapshot artifact; this file is not an ERP Raw input."""
    profile = contract["dataset_profile"]["phase_1"]
    first_date = date.fromisoformat(profile["first_snapshot_date"])
    last_date = date.fromisoformat(profile["last_snapshot_date"])
    expected_count = int(profile["expected_snapshot_count"])
    cutoff_time = time.fromisoformat(profile["inventory_snapshot_cutoff_utc"])

    snapshot_dates = []
    current_date = first_date
    while current_date <= last_date:
        snapshot_dates.append(current_date)
        current_date += timedelta(days=7)
    if len(snapshot_dates) != expected_count:
        raise AssertionError(
            f"Contract expects {expected_count} weekly snapshots; derived {len(snapshot_dates)}."
        )

    # Separate RNG keeps existing master/CDC output stable for the same seed.
    snapshot_rng = random.Random(seed ^ 0x5EED2026)
    reorder_by_product = {
        product["product_id"]: round(snapshot_rng.uniform(0, 100), 3)
        for product in products
    }
    product_cost = {product["product_id"]: product["unit_cost"] for product in products}
    known_products = set(product_cost)
    known_stores = {store["store_id"] for store in stores}

    by_key: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        key = (event["product_id"], event["store_id"])
        if key[0] not in known_products or key[1] not in known_stores:
            raise AssertionError(f"CDC event references unknown product-store key: {key}")
        by_key[key].append(event)

    for key_events in by_key.values():
        key_events.sort(key=lambda event: int(event["seq"]))
        for event in key_events:
            event["_parsed_ts"] = datetime.fromisoformat(
                event["ts"].replace("Z", "+00:00")
            ).astimezone(UTC)

    snapshots = []
    for snapshot_date in snapshot_dates:
        cutoff = datetime.combine(snapshot_date, cutoff_time, tzinfo=UTC)
        for (product_id, store_id), key_events in sorted(by_key.items()):
            eligible = [event for event in key_events if event["_parsed_ts"] <= cutoff]
            if not eligible:
                continue
            latest = eligible[-1]
            if latest["op"] == "D":
                continue

            quantity_on_hand = float(latest["quantity_on_hand"])
            quantity_reserved = round(
                snapshot_rng.uniform(0, quantity_on_hand), 3
            )
            if quantity_reserved > quantity_on_hand:
                raise AssertionError("Generated quantity_reserved exceeds quantity_on_hand.")

            snapshots.append({
                "snapshot_date": snapshot_date.isoformat(),
                "product_id": product_id,
                "store_id": store_id,
                "quantity_on_hand": f"{quantity_on_hand:.3f}",
                "quantity_reserved": f"{quantity_reserved:.3f}",
                "reorder_level": f"{reorder_by_product[product_id]:.3f}",
                "unit_cost": product_cost[product_id],
            })

    return snapshots



def generate_pos_sources(output_dir: Path, products: list[dict[str, Any]],
                         stores: list[dict[str, Any]], customers: list[dict[str, Any]],
                         seed: int, rates: dict[str, float],
                         customer_duplicate_candidates: list[dict[str, Any]]) -> dict[str, int]:
    """Generate deterministic synthetic POS deliveries and a row-level issue manifest."""
    rng = random.Random(seed ^ 0x504F535F)
    manifest: list[dict[str, Any]] = []
    daily_fields = ["transaction_id", "transaction_line_id", "store_id", "business_date",
                    "customer_id", "product_id", "quantity", "unit_price", "discount_amount",
                    "line_total", "payment_method", "transaction_status", "cashier_id",
                    "invoice_id", "currency_code"]
    tx_id = 0
    daily_file_count = 0
    all_rows: list[dict[str, Any]] = []
    daily_root = output_dir / "pos" / "daily"
    for store in stores:
        for day_offset in range(90):
            business_day = date(2026, 9, 1) + timedelta(days=day_offset)
            if rng.random() < rates["missing_branch_day"]:
                manifest.append({"problem_id":"missing_branch_day","artifact_path":"",
                    "record_id":f'{store["store_id"]}:{business_day.isoformat()}',
                    "injected_rate":rates["missing_branch_day"],"details":"Branch-day file intentionally absent"})
                continue
            rows = []
            volume_factor = 2.8 if business_day == date(2026, 11, 27) else 1.0
            for n in range(max(5, int(rng.randint(5, 12) * volume_factor))):
                product = rng.choice(products)
                quantity = round(rng.uniform(1, 4), 3)
                price = float(product["unit_price"])
                cashier_id = f"CSH{(n % 12) + 1:03d}"
                status = "cancelled" if rng.random() < 0.025 else "completed"
                if cashier_id in {"CSH011", "CSH012"} and n % 3 == 0:
                    status = "cancelled"
                row = {
                    "transaction_id":f"TX{tx_id:010d}", "transaction_line_id":f"LN{tx_id:010d}",
                    "store_id":store["store_id"], "business_date":business_day.isoformat(),
                    "customer_id":rng.choice(customers)["customer_id"], "product_id":product["product_id"],
                    "quantity":f"{quantity:.3f}", "unit_price":f"{price:.2f}",
                    "discount_amount":"0.00", "line_total":f"{quantity*price:.2f}",
                    "payment_method":rng.choice(["cash","card","wallet"]), "transaction_status":status,
                    "cashier_id":cashier_id, "invoice_id":f"INV{tx_id:010d}", "currency_code":"EGP"
                }
                for rate_key, field, value, issue, detail in [
                    ("negative_price","unit_price","-1.00","negative_price","Negative POS unit price"),
                    ("unknown_item_code","product_id","ERP-UNKNOWN","unknown_item_code","Product code absent from ERP"),
                    ("future_date","business_date","2026-12-15","future_business_date","Date outside Phase 1 window"),
                ]:
                    if rng.random() < rates[rate_key]:
                        row[field] = value
                        if issue == "negative_price": row["line_total"] = "-1.00"
                        manifest.append({"problem_id":issue,"artifact_path":"",
                            "record_id":row["transaction_line_id"],"injected_rate":rates[rate_key],"details":detail})
                if rng.random() < rates["orphan_return"]:
                    row["transaction_status"] = "returned"
                    row["invoice_id"] = ""
                    manifest.append({"problem_id":"return_without_original_invoice","artifact_path":"",
                        "record_id":row["transaction_id"],"injected_rate":rates["orphan_return"],
                        "details":"Return has no original invoice reference"})
                rows.append(row)
                all_rows.append(row)
                tx_id += 1
            relative = Path(f'branch_id={store["store_id"]}') / f'business_date={business_day.isoformat()}' / f'pos_{store["store_id"]}_{business_day.isoformat()}.csv'
            target = daily_root / relative
            write_csv(target, rows, daily_fields)
            daily_file_count += 1
            if rng.random() < rates["late_branch_file"]:
                manifest.append({"problem_id":"late_branch_file","artifact_path":str(target.relative_to(output_dir)),
                    "record_id":target.name,"injected_rate":rates["late_branch_file"],"details":"Delivery intentionally delayed"})
            if rng.random() < rates["duplicate_file_delivery"]:
                duplicate = target.with_name(target.stem + "_duplicate_delivery.csv")
                write_csv(duplicate, rows, daily_fields)
                manifest.append({"problem_id":"duplicate_file_delivery","artifact_path":str(duplicate.relative_to(output_dir)),
                    "record_id":target.name,"injected_rate":rates["duplicate_file_delivery"],"details":"Same source payload delivered twice"})
    # Map injected row-level problems to their source file using the transaction ID.
    tx_file = {}
    for file_path in daily_root.rglob("*.csv"):
        if "_duplicate_delivery" in file_path.name: continue
        with file_path.open("r", encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                tx_file[row["transaction_line_id"]] = str(file_path.relative_to(output_dir))
                tx_file[row["transaction_id"]] = str(file_path.relative_to(output_dir))
    for issue in manifest:
        if not issue["artifact_path"] and issue["record_id"] in tx_file:
            issue["artifact_path"] = tx_file[issue["record_id"]]
    # Product price history supports SCD Type 2 practice.
    price_history = []
    for product in products:
        effective = date(2026, 10, 1) + timedelta(days=rng.randint(0, 55))
        old_price = float(product["unit_price"])
        new_price = round(old_price * rng.uniform(0.92, 1.12), 2)
        price_history.extend([
            {"product_id":product["product_id"],"effective_from":"2026-09-01",
             "effective_to":effective.isoformat(),"unit_price":f"{old_price:.2f}","is_current":False},
            {"product_id":product["product_id"],"effective_from":effective.isoformat(),
             "effective_to":"","unit_price":f"{new_price:.2f}","is_current":True},
        ])
    write_csv(output_dir/"pos"/"product_price_history.csv", price_history, list(price_history[0]))
    promotions = [
        {"promotion_id":"PROMO-SEP","promotion_name":"September Value Week","start_date":"2026-09-10","end_date":"2026-09-17"},
        {"promotion_id":"PROMO-BF26","promotion_name":"Black Friday","start_date":"2026-11-27","end_date":"2026-11-30"},
    ]
    write_csv(output_dir/"pos"/"promotions.csv", promotions, list(promotions[0]))
    seasonal = [
        {"event":"Ramadan","event_date":"2026-02-18","seasonal_multiplier":2.5,"in_phase1_window":False},
        {"event":"Black Friday","event_date":"2026-11-27","seasonal_multiplier":2.8,"in_phase1_window":True},
    ]
    write_csv(output_dir/"pos"/"seasonal_events.csv", seasonal, list(seasonal[0]))
    cashiers = [{"cashier_id":f"CSH{i:03d}","cancellation_rate":0.72 if i in (11,12) else 0.025,
                 "pattern":"abnormal" if i in (11,12) else "normal"} for i in range(1,13)]
    write_csv(output_dir/"pos"/"cashier_cancellation_patterns.csv", cashiers, list(cashiers[0]))
    for cashier in cashiers:
        if cashier["pattern"] == "abnormal":
            manifest.append({"problem_id":"abnormal_cashier_cancellations","artifact_path":"pos/cashier_cancellation_patterns.csv",
                "record_id":cashier["cashier_id"],"injected_rate":cashier["cancellation_rate"],
                "details":"Synthetic high cancellation rate"})
    gaps = []
    for store in stores:
        for product in products[:max(1, int(len(products) * rates["inventory_gap"]))]:
            system_qty = round(rng.uniform(0, 80), 3)
            physical_qty = round(max(0, system_qty + rng.uniform(-12, 12)), 3)
            gaps.append({"store_id":store["store_id"],"product_id":product["product_id"],
                         "system_quantity":system_qty,"physical_quantity":physical_qty,
                         "variance":round(physical_qty-system_qty, 3)})
    write_csv(output_dir/"inventory"/"physical_count_gaps.csv", gaps, list(gaps[0]))
    manifest.append({"problem_id":"system_physical_inventory_gap","artifact_path":"inventory/physical_count_gaps.csv",
        "record_id":f"{len(gaps)}-count-lines","injected_rate":rates["inventory_gap"],
        "details":"Physical count differs from system quantity"})
    missing_categories = [{"product_id":p["product_id"],"category":"","original_category":p["category"]} for p in products[:5]]
    write_csv(output_dir/"master"/"missing_categories.csv", missing_categories, list(missing_categories[0]))
    manifest.append({"problem_id":"missing_product_category","artifact_path":"master/missing_categories.csv",
        "record_id":"five-products","injected_rate":0.01,"details":"Category intentionally blank"})
    write_csv(
        output_dir / "master" / "customer_duplicate_candidates.csv",
        customer_duplicate_candidates,
        list(customer_duplicate_candidates[0]),
    )
    for candidate in customer_duplicate_candidates:
        manifest.append({
            "problem_id": candidate["match_type"],
            "artifact_path": "master/customers.csv",
            "record_id": candidate["candidate_customer_id"],
            "injected_rate": 1.0,
            "details": (
                f"Compared with {candidate['customer_id']} using normalized phone "
                f"and normalized full name only; email is ignored. "
                f"Expected action: {candidate['expected_action']}."
            ),
        })
    manifest.extend([
        {"problem_id":"late_cdc_event","artifact_path":"inventory/messy_cdc_events.csv","record_id":"late_initial_insert",
         "injected_rate":1.0,"details":"Initial CDC insert delivered after later events"},
        {"problem_id":"out_of_order_cdc_delivery","artifact_path":"inventory/messy_cdc_events.csv","record_id":"shuffled_delivery",
         "injected_rate":1.0,"details":"CDC rows shuffled before delivery"},
    ])
    write_csv(output_dir/"problems_manifest.csv", manifest,
              ["problem_id","artifact_path","record_id","injected_rate","details"])
    return {"pos_daily_files":daily_file_count,"pos_rows":len(all_rows),"problems_manifest_rows":len(manifest)}



def generate_failure_test_files(output_dir: Path, large_file_mb: int = 100) -> dict[str, int]:
    """Write isolated parser/load failure fixtures; never include these in the Raw upload set."""
    failure_root = output_dir / "failure_tests"
    schema_rows = [{"transaction_id":"FIX-001","store_id":"STR001","business_date":"2026-09-01",
                    "product_id":"PRD001","quantity":1,"unexpected_source_column":"v2"},
                   {"transaction_id":"FIX-002","store_id":"STR001","business_date":"2026-09-01",
                    "product_id":"PRD002","quantity":2,"unexpected_source_column":"v2"}]
    write_csv(failure_root / "schema_extra_column.csv", schema_rows, list(schema_rows[0]))
    two_day_rows = [
        {"transaction_id":"FIX-DAY-1","store_id":"STR001","business_date":"2026-09-01","product_id":"PRD001","quantity":1},
        {"transaction_id":"FIX-DAY-2","store_id":"STR001","business_date":"2026-09-02","product_id":"PRD002","quantity":2},
    ]
    write_csv(failure_root / "two_days_one_file.csv", two_day_rows, list(two_day_rows[0]))
    large_path = failure_root / "large_file.csv"
    large_path.parent.mkdir(parents=True, exist_ok=True)
    target_bytes = large_file_mb * 1024 * 1024
    with large_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["row_id", "payload"])
        row_id = 0
        while handle.tell() < target_bytes:
            writer.writerow([row_id, "L" * 900])
            row_id += 1
    return {"large_file_bytes": large_path.stat().st_size, "large_file_rows": row_id}


def generate(contract_path: Path, output_dir: Path, seed: int) -> dict[str, Any]:
    contract = validate_contract(contract_path)
    rng = random.Random(seed)
    cities = contract["reference_entities"]["city_coordinates"]["rows"]
    products, stores, customers = generate_master_data(rng, cities)
    base_customer_count = len(customers)
    customer_duplicate_candidates = inject_customer_phone_duplicates(customers)
    baseline, truth = generate_inventory(rng, products, stores)
    messy = build_messy_delivery(baseline, rng)
    quarantine = build_quarantine_inputs(baseline)
    test_scenarios = build_cdc_test_scenarios()
    inventory_snapshots = generate_inventory_snapshots(
        baseline, products, stores, contract, seed
    )
    generation_config = contract["dataset_profile"]["phase_1"]["synthetic_generation"]
    pos_summary = generate_pos_sources(
        output_dir, products, stores, customers, seed,
        generation_config["synthetic_problem_rates"], customer_duplicate_candidates,
    )
    failure_summary = generate_failure_test_files(
        output_dir, int(generation_config.get("large_file_fixture_mb", 100))
    )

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
    write_csv(output_dir / "inventory" / "inventory_cdc_test_scenarios.csv", test_scenarios,
              ["scenario_id", "arrival_order"] + CDC_FIELDS + ["expected_behavior"])
    # Derived Gold artifact for local validation only; do not upload this file to Raw.
    write_csv(
        output_dir / "derived" / "fact_inventory_snapshot.csv",
        inventory_snapshots,
        [
            "snapshot_date", "product_id", "store_id", "quantity_on_hand",
            "quantity_reserved", "reorder_level", "unit_cost",
        ],
    )

    summary = {
        "contract_version": contract["contract"]["version"],
        "seed": seed,
        "products": len(products), "stores": len(stores), "customers": base_customer_count,
        "customer_rows_including_duplicates": len(customers),
        "customer_duplicate_rows": len(customer_duplicate_candidates),
        "baseline_events": len(baseline), "messy_deliveries": len(messy),
        "ground_truth_keys": len(truth), "quarantine_fixtures": len(quarantine),
        "inventory_snapshot_rows": len(inventory_snapshots),
        "inventory_snapshot_expected_rows_assumption": int(
            contract["dataset_profile"]["phase_1"]["inventory_snapshot_rows"]["expected_value"]
        ),
        "explicit_cdc_test_scenario_rows": len(test_scenarios),
        "sequence_gaps": count_sequence_gaps(baseline),
        "water_named_products": sum("water" in p["product_name"].lower() for p in products),
        "stores_per_city": {row["city"]: sum(s["city"] == row["city"] for s in stores) for row in cities},
        "baseline_matches_ground_truth": True,
        "messy_matches_ground_truth": True,
        "ground_truth_method": "direct state transitions; not reconstructed from CDC",
        **failure_summary,
        **pos_summary,
    }
    (output_dir / "generation_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate deterministic Phase 1 synthetic retail data.")
    parser.add_argument("--contract", type=Path, default=Path("contracts/data_contract.yaml"))
    parser.add_argument("--output-dir", type=Path, default=Path("local_data/phase1"))
    parser.add_argument("--seed", type=int, default=20261130)
    args = parser.parse_args()
    print(json.dumps(generate(args.contract, args.output_dir, args.seed), indent=2))


if __name__ == "__main__":
    main()
