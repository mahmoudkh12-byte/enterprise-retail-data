"""Readers for raw/erp, raw/pos, and raw/meta ingestion sources."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

SUPPORTED_SUFFIXES = (".csv", ".jsonl", ".json")


def read_records_file(file_path: Path) -> list[dict[str, Any]]:
    """Read rows from a single CSV, JSONL, or JSON file."""
    suffix = file_path.suffix.lower()
    if suffix == ".csv":
        with file_path.open("r", encoding="utf-8-sig", newline="") as f:
            return [dict(row) for row in csv.DictReader(f)]
    if suffix == ".jsonl":
        rows: list[dict[str, Any]] = []
        with file_path.open("r", encoding="utf-8") as f:
            for line in f:
                cleaned = line.strip()
                if cleaned:
                    rows.append(json.loads(cleaned))
        return rows
    if suffix == ".json":
        payload = json.loads(file_path.read_text(encoding="utf-8"))
        if isinstance(payload, list):
            return [dict(item) for item in payload if isinstance(item, dict)]
        if isinstance(payload, dict):
            return [dict(payload)]
    return []


def infer_entity_name(file_stem: str, fallback: str) -> str:
    """Infer target entity name from file stem or source fallback."""
    lowered = file_stem.lower()
    known_entities = (
        "customers",
        "products",
        "stores",
        "pos_transactions",
        "raw_pos_daily",
        "problems_manifest",
    )
    for name in known_entities:
        if name in lowered:
            return name
    return fallback


def read_source_entities(
    source_dir: Path,
    fallback: str,
) -> dict[str, list[dict[str, Any]]]:
    """Read all supported files under source_dir grouped by entity."""
    if not source_dir.exists() or not source_dir.is_dir():
        return {}
    grouped: dict[str, list[dict[str, Any]]] = {}
    for suffix in SUPPORTED_SUFFIXES:
        for fpath in sorted(source_dir.rglob(f"*{suffix}")):
            entity = infer_entity_name(fpath.stem, fallback)
            grouped.setdefault(entity, []).extend(
                read_records_file(fpath))
    return grouped


def resolve_raw_sources(
    raw_root: str | Path = "raw",
    sample_root: str | Path = "data/sample",
) -> dict[str, Path]:
    """Resolve erp, pos, and meta directories from raw_root or sample_root."""
    raw_base = Path(raw_root)
    sample_base = Path(sample_root)
    sources = {
        "erp": raw_base / "erp",
        "pos": raw_base / "pos",
        "meta": raw_base / "meta",
    }
    if not any(p.exists() for p in sources.values()) and sample_base.exists():
        return {
            "erp": sample_base / "erp",
            "pos": sample_base / "pos",
            "meta": sample_base / "meta",
        }
    return sources
