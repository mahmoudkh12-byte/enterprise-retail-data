"""Customer deduplication and conflict isolation for Phase 1 ingestion."""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Any

from ingestion.quarantine import add_quarantine_record


def _is_blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def _normalize_row_signature(row: dict[str, Any]) -> str:
    cleaned = {
        k: (v.strip().lower() if isinstance(v, str) else v)
        for k, v in row.items()
    }
    return json.dumps(cleaned, sort_keys=True, separators=(",", ":"), default=str)


def deduplicate_customers(
    rows: list[dict[str, Any]],
    key_field: str = "customer_id",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, int]]:
    """Deduplicate customer rows by `key_field` and quarantine conflicting payloads.

    Exact/normalized duplicate rows with identical content keep one valid record.
    Records with missing key or conflicting payloads for the same key are sent
    to `quarantine` rather than silently dropped.
    """
    quarantined: list[dict[str, Any]] = []
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for row in rows:
        payload = dict(row)
        raw_key = payload.get(key_field)
        if _is_blank(raw_key):
            add_quarantine_record(
                quarantined_rows=quarantined,
                row=payload,
                reason=f"missing_{key_field}",
                entity="customers",
            )
            continue
        groups[str(raw_key).strip()].append(payload)

    accepted: list[dict[str, Any]] = []
    duplicates_collapsed = 0

    for _key, group_rows in groups.items():
        signatures = {_normalize_row_signature(r) for r in group_rows}
        if len(signatures) > 1:
            for r in group_rows:
                add_quarantine_record(
                    quarantined_rows=quarantined,
                    row=r,
                    reason="conflicting_customer_record",
                    entity="customers",
                )
            continue

        accepted.append(group_rows[0])
        if len(group_rows) > 1:
            duplicates_collapsed += len(group_rows) - 1

    stats = {
        "input_rows": len(rows),
        "accepted_rows": len(accepted),
        "quarantined_rows": len(quarantined),
        "duplicates_collapsed": duplicates_collapsed,
    }
    return accepted, quarantined, stats
