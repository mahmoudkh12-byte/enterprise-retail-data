"""Writers for curated datasets and quarantined records in Phase 1 ingestion."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


def _atomic_write_text(target_path: Path, content: str) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.tmp")
    try:
        tmp_path.write_text(content, encoding="utf-8")
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def write_curated_records(
    output_root: str | Path,
    entity: str,
    rows: list[dict[str, Any]],
) -> Path:
    """Write accepted records for `entity` under `<output_root>/curated/<entity>/records.jsonl`."""
    root = Path(output_root)
    out_file = root / "curated" / entity / "records.jsonl"
    lines = [json.dumps(row, ensure_ascii=False, default=str) for row in rows]
    payload = ("\n".join(lines) + "\n") if lines else ""
    _atomic_write_text(out_file, payload)
    return out_file


def write_quarantine_records(
    output_root: str | Path,
    quarantined_rows: list[dict[str, Any]],
    entity: str | None = None,
) -> Path:
    """Write quarantined records (with failure reasons) without deleting any row."""
    root = Path(output_root)
    if entity:
        out_file = root / "quarantine" / entity / "quarantined.jsonl"
    else:
        out_file = root / "quarantine" / "quarantined.jsonl"
    lines = [json.dumps(rec, ensure_ascii=False, default=str) for rec in quarantined_rows]
    payload = ("\n".join(lines) + "\n") if lines else ""
    _atomic_write_text(out_file, payload)
    return out_file
