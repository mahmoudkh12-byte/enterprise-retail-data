"""Quarantine helpers for separating invalid or conflicting records without deletion."""

from __future__ import annotations

from typing import Any


def add_quarantine_record(
    quarantined_rows: list[dict[str, Any]],
    row: dict[str, Any],
    reason: str,
    entity: str | None = None,
) -> None:
    """Append a rejected/conflicting row with its reason instead of deleting it."""
    record: dict[str, Any] = {
        "row": dict(row),
        "reason": reason,
    }
    if entity is not None:
        record["entity"] = entity
    quarantined_rows.append(record)


def partition_valid_and_quarantined(
    rows: list[dict[str, Any]],
    validator_fn,
    entity: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split rows into valid rows and quarantined rows with explicit failure reasons.

    `validator_fn(row)` should return `None` when valid, or a non-empty reason
    string when invalid.
    """
    valid_rows: list[dict[str, Any]] = []
    quarantined_rows: list[dict[str, Any]] = []

    for row in rows:
        reason = validator_fn(row)
        if reason:
            add_quarantine_record(
                quarantined_rows=quarantined_rows,
                row=row,
                reason=str(reason),
                entity=entity,
            )
        else:
            valid_rows.append(dict(row))

    return valid_rows, quarantined_rows
