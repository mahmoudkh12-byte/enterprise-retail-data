"""End-to-end sample/raw ingestion runner for quality, dedup, quarantine, and curated outputs."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

from ingestion.customer_dedup import deduplicate_customers
from ingestion.quality import check_quality_rows
from ingestion.writers import write_curated_records, write_quarantine_records


def _load_csv_rows(csv_path: Path) -> list[dict[str, Any]]:
    with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
        return [dict(row) for row in csv.DictReader(f)]


def _load_jsonl_rows(jsonl_path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with jsonl_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def run_sample_pipeline(
    sample_root: str | Path = "data/sample",
    output_root: str | Path = "local_data/phase1",
) -> dict[str, Any]:
    """Run quality checks, customer deduplication, quarantine isolation, and curated writes."""
    src = Path(sample_root)
    out = Path(output_root)
    all_quarantined: list[dict[str, Any]] = []
    summary: dict[str, Any] = {}

    # 1. Customers (quality + deduplication + quarantine)
    customers_file = src / "erp" / "customers.csv"
    if customers_file.exists():
        raw_customers = _load_csv_rows(customers_file)
        valid_cust, q_cust_quality = check_quality_rows(raw_customers, "customers")
        clean_customers, q_cust_dedup, dedup_stats = deduplicate_customers(valid_cust)
        entity_q = q_cust_quality + q_cust_dedup
        all_quarantined.extend(entity_q)
        write_curated_records(out, "customers", clean_customers)
        write_quarantine_records(out, entity_q, entity="customers")
        summary["customers"] = {
            "input": len(raw_customers),
            "curated": len(clean_customers),
            "quarantined": len(entity_q),
            **dedup_stats,
        }

    # 2. Products & Stores (quality + quarantine + curated)
    for entity in ("products", "stores"):
        entity_file = src / "erp" / f"{entity}.csv"
        if entity_file.exists():
            raw_rows = _load_csv_rows(entity_file)
            valid_rows, q_rows = check_quality_rows(raw_rows, entity)
            all_quarantined.extend(q_rows)
            write_curated_records(out, entity, valid_rows)
            write_quarantine_records(out, q_rows, entity=entity)
            summary[entity] = {
                "input": len(raw_rows),
                "curated": len(valid_rows),
                "quarantined": len(q_rows),
            }

    # 3. POS daily sample rows (quality + quarantine + curated)
    pos_file = src / "pos" / "pos_transactions.csv"
    if pos_file.exists():
        pos_rows = _load_csv_rows(pos_file)
        valid_pos, q_pos = check_quality_rows(pos_rows, "pos_transactions")
        all_quarantined.extend(q_pos)
        write_curated_records(out, "pos_transactions", valid_pos)
        write_quarantine_records(out, q_pos, entity="pos_transactions")
        summary["pos_transactions"] = {
            "input": len(pos_rows),
            "curated": len(valid_pos),
            "quarantined": len(q_pos),
        }

    quarantine_all_path = write_quarantine_records(out, all_quarantined)
    summary["total_quarantined"] = len(all_quarantined)
    summary["quarantine_file"] = str(quarantine_all_path)
    return summary


if __name__ == "__main__":
    result = run_sample_pipeline()
    print(json.dumps(result, indent=2, ensure_ascii=False))
