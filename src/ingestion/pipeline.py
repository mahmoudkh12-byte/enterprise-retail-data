"""Ingestion pipeline from raw (erp, pos, meta) to curated and quarantine."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

from src.ingestion.customer_dedup import deduplicate_customers
from src.ingestion.quality import check_quality_rows
from src.ingestion.writers import write_curated_records, write_quarantine_records


def _load_records_from_file(file_path: Path) -> list[dict[str, Any]]:
    suffix = file_path.suffix.lower()
    if suffix == ".csv":
        with file_path.open("r", encoding="utf-8-sig", newline="") as f:
            return [dict(row) for row in csv.DictReader(f)]
    if suffix == ".jsonl":
        rows: list[dict[str, Any]] = []
        with file_path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
        return rows
    if suffix == ".json":
        data = json.loads(file_path.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return [dict(item) for item in data if isinstance(item, dict)]
        if isinstance(data, dict):
            return [dict(data)]
    return []


def _collect_source_rows(source_dir: Path) -> list[dict[str, Any]]:
    if not source_dir.exists() or not source_dir.is_dir():
        return []
    rows: list[dict[str, Any]] = []
    patterns = ("*.csv", "*.jsonl", "*.json")
    files: list[Path] = []
    for pat in patterns:
        files.extend(sorted(source_dir.rglob(pat)))
    for file_path in files:
        rows.extend(_load_records_from_file(file_path))
    return rows


def _infer_entity_name(file_stem: str, fallback: str) -> str:
    stem = file_stem.lower()
    for candidate in (
        "customers",
        "products",
        "stores",
        "pos_transactions",
        "raw_pos_daily",
        "problems_manifest",
    ):
        if candidate in stem:
            return candidate
    return fallback


def run_ingestion_pipeline(
    raw_root: str | Path = "raw",
    sample_root: str | Path = "data/sample",
    output_root: str | Path = "local_data/phase1",
) -> dict[str, Any]:
    """Ingest raw/erp, raw/pos, and raw/meta into curated & quarantine."""
    raw_base = Path(raw_root)
    sample_base = Path(sample_root)
    out = Path(output_root)
    all_quarantined: list[dict[str, Any]] = []
    summary: dict[str, Any] = {}

    sources = {
        "erp": raw_base / "erp",
        "pos": raw_base / "pos",
        "meta": raw_base / "meta",
    }

    has_any_raw = any(p.exists() for p in sources.values())
    if not has_any_raw and sample_base.exists():
        sources = {
            "erp": sample_base / "erp",
            "pos": sample_base / "pos",
            "meta": sample_base / "meta",
        }

    for source_name, source_dir in sources.items():
        if not source_dir.exists():
            summary[source_name] = {"status": "missing_path", "rows": 0}
            continue

        grouped: dict[str, list[dict[str, Any]]] = {}
        for pat in ("*.csv", "*.jsonl", "*.json"):
            for fpath in sorted(source_dir.rglob(pat)):
                entity = _infer_entity_name(fpath.stem, source_name)
                grouped.setdefault(entity, []).extend(_load_records_from_file(fpath))

        source_summary: dict[str, Any] = {}
        for entity, raw_rows in grouped.items():
            try:
                valid_rows, q_quality = check_quality_rows(raw_rows, entity)
            except KeyError:
                valid_rows, q_quality = list(raw_rows), []

            if entity == "customers":
                clean_rows, q_dedup, dedup_stats = deduplicate_customers(
                    valid_rows
                )
                entity_q = q_quality + q_dedup
                write_curated_records(out, entity, clean_rows)
                write_quarantine_records(out, entity_q, entity=entity)
                all_quarantined.extend(entity_q)
                source_summary[entity] = {
                    "input": len(raw_rows),
                    "curated": len(clean_rows),
                    "quarantined": len(entity_q),
                    **dedup_stats,
                }
            else:
                write_curated_records(out, entity, valid_rows)
                write_quarantine_records(out, q_quality, entity=entity)
                all_quarantined.extend(q_quality)
                source_summary[entity] = {
                    "input": len(raw_rows),
                    "curated": len(valid_rows),
                    "quarantined": len(q_quality),
                }

        summary[source_name] = source_summary

    q_all_path = write_quarantine_records(out, all_quarantined)
    summary["total_quarantined"] = len(all_quarantined)
    summary["quarantine_file"] = str(q_all_path)
    return summary


if __name__ == "__main__":
    result = run_ingestion_pipeline()
    print(json.dumps(result, indent=2, ensure_ascii=False))
