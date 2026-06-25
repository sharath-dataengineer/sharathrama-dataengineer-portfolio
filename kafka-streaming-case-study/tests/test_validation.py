"""
Tests for inline streaming DQ validation.

Pure-Python — no Spark required. These pin the row-level rules that
streaming_pipeline.py applies vectorized in each micro-batch.
"""

from datetime import datetime

import pytest

from validation import is_valid, validate_row


def good_row(**overrides) -> dict:
    row = {
        "transaction_id": "t-001",
        "company_id": "C1",
        "amount": 49.99,
        "source_system": "billing",
        "event_ts": datetime(2024, 4, 15, 9, 30),
    }
    row.update(overrides)
    return row


def test_valid_row_passes():
    assert validate_row(good_row()) is None
    assert is_valid(good_row()) is True


@pytest.mark.parametrize("overrides,reason", [
    ({"transaction_id": None}, "null_transaction_id"),
    ({"company_id": None}, "null_company_id"),
    ({"amount": None}, "amount_out_of_range"),
    ({"amount": 0.0}, "amount_out_of_range"),
    ({"amount": 5_000_000.0}, "amount_out_of_range"),
    ({"source_system": "ftp"}, "unknown_source_system"),
    ({"event_ts": None}, "null_event_ts"),
])
def test_invalid_rows_get_quarantine_reason(overrides, reason):
    assert validate_row(good_row(**overrides)) == reason
    assert is_valid(good_row(**overrides)) is False


def test_validation_precedence_null_id_before_amount():
    """A row failing multiple rules reports the first/most-specific reason."""
    row = good_row(transaction_id=None, amount=-1)
    assert validate_row(row) == "null_transaction_id"


def test_amount_boundaries_are_inclusive():
    assert is_valid(good_row(amount=0.01)) is True
    assert is_valid(good_row(amount=1_000_000.0)) is True
