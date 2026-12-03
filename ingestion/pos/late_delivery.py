"""Idempotent handling for late and redelivered POS files.

The source transaction timestamp, not the file arrival time, determines the
sales date. Callers should MERGE accepted_rows by transaction_line_id and
recompute only affected_sales_dates.
"""

import json
from collections import defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

KEY_FIELD = "transaction_line_id"
TIMESTAMP_FIELD = "transaction_datetime"


def _sales_date(row, timezone):
    timestamp = row.get(TIMESTAMP_FIELD)
    if not isinstance(timestamp, str) or not timestamp.strip():
        raise ValueError("missing_transaction_datetime")

    normalized = timestamp.strip().replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        raise ValueError("transaction_datetime_must_include_timezone")

    return parsed.astimezone(timezone).date().isoformat()


def _signature(row):
    return json.dumps(row, sort_keys=True, separators=(",", ":"), default=str)


def reconcile_pos_delivery(existing_rows, incoming_rows, timezone_name="Africa/Cairo"):
    """Reconcile one POS delivery against previously accepted rows.

    Exact re-deliveries are idempotent. If one business key has different
    payloads, every version of that key is quarantined. Late rows retain their
    original transaction_datetime and identify the sales-date partitions
    that need recomputation.
    """
    timezone = ZoneInfo(timezone_name)
    groups = defaultdict(list)
    quarantined = []
    incoming_valid_keys = set()

    for source, rows in (("existing", existing_rows), ("incoming", incoming_rows)):
        for row in rows:
            payload = dict(row)
            key = payload.get(KEY_FIELD)
            if not isinstance(key, str) or not key.strip():
                quarantined.append({"row": payload, "reason": "missing_transaction_line_id"})
                continue

            try:
                sales_date = _sales_date(payload, timezone)
            except (TypeError, ValueError):
                quarantined.append({"row": payload, "reason": "invalid_transaction_datetime"})
                continue

            if source == "incoming":
                incoming_valid_keys.add(key)
            groups[key].append(
                {
                    "source": source,
                    "row": payload,
                    "sales_date": sales_date,
                    "signature": _signature(payload),
                }
            )

    accepted = []
    affected_dates = set()
    duplicate_rows_ignored = 0
    redelivered_rows_ignored = 0

    for key, records in groups.items():
        signatures = {record["signature"] for record in records}
        if len(signatures) > 1:
            for record in records:
                quarantined.append(
                    {"row": record["row"], "reason": "conflicting_business_key"}
                )
            if key in incoming_valid_keys:
                affected_dates.update(record["sales_date"] for record in records)
            continue

        existing_records = [record for record in records if record["source"] == "existing"]
        chosen = existing_records[0] if existing_records else records[0]
        accepted.append(chosen["row"])
        duplicate_rows_ignored += len(records) - 1
        if existing_records:
            redelivered_rows_ignored += sum(
                record["source"] == "incoming" for record in records
            )
        if key in incoming_valid_keys:
            affected_dates.update(record["sales_date"] for record in records)

    return {
        "accepted_rows": accepted,
        "quarantined_rows": quarantined,
        "affected_sales_dates": sorted(affected_dates),
        "duplicate_rows_ignored": duplicate_rows_ignored,
        "redelivered_rows_ignored": redelivered_rows_ignored,
    }
