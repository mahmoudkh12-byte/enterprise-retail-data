from ingestion.pos.late_delivery import reconcile_pos_delivery


def make_row(line_id, timestamp, quantity=1):
    return {
        "transaction_line_id": line_id,
        "transaction_id": "POS-100",
        "store_id": "STORE-01",
        "product_id": "PROD-01",
        "transaction_datetime": timestamp,
        "quantity": quantity,
        "unit_price": 100.0,
        "discount_amount": 0.0,
        "line_total": 100.0 * quantity,
        "currency_code": "EGP",
    }


def test_late_file_uses_original_transaction_date_in_cairo_timezone():
    late_row = make_row("LINE-1", "2026-09-01T22:30:00Z")

    result = reconcile_pos_delivery([], [late_row])

    assert result["accepted_rows"] == [late_row]
    assert result["affected_sales_dates"] == ["2026-09-02"]


def test_exact_redelivery_is_idempotent():
    row = make_row("LINE-2", "2026-09-03T10:00:00Z")

    result = reconcile_pos_delivery([row], [row])

    assert result["accepted_rows"] == [row]
    assert result["quarantined_rows"] == []
    assert result["duplicate_rows_ignored"] == 1
    assert result["redelivered_rows_ignored"] == 1
    assert result["affected_sales_dates"] == ["2026-09-03"]


def test_all_versions_of_conflicting_business_key_are_quarantined():
    existing = make_row("LINE-3", "2026-09-04T10:00:00Z", quantity=1)
    conflicting = make_row("LINE-3", "2026-09-05T10:00:00Z", quantity=2)

    result = reconcile_pos_delivery([existing], [conflicting])

    assert result["accepted_rows"] == []
    assert len(result["quarantined_rows"]) == 2
    assert {
        item["reason"] for item in result["quarantined_rows"]
    } == {"conflicting_business_key"}
    assert result["affected_sales_dates"] == ["2026-09-04", "2026-09-05"]


def test_missing_transaction_timestamp_is_quarantined():
    invalid = {"transaction_line_id": "LINE-4", "quantity": 1}

    result = reconcile_pos_delivery([], [invalid])

    assert result["accepted_rows"] == []
    assert result["quarantined_rows"] == [
        {"row": invalid, "reason": "invalid_transaction_datetime"}
    ]
    assert result["affected_sales_dates"] == []
