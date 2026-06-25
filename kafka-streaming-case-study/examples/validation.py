"""
Inline streaming DQ rules — the single source of truth for what counts as a
valid transaction row. streaming_pipeline.py imports these constants/logic so
the vectorized Spark check and this pure-Python reference never drift apart.

`validate_row` returns None for a valid row, or a failure-reason string for a
row that must be routed to the quarantine topic — never silently dropped.
"""

from typing import Optional

VALID_SOURCE_SYSTEMS = {"crm", "billing", "payments", "web", "mobile"}
AMOUNT_BOUNDS = (0.01, 1_000_000.0)


def validate_row(row: dict) -> Optional[str]:
    """Return a quarantine reason, or None if the row is valid."""
    if row.get("transaction_id") is None:
        return "null_transaction_id"
    if row.get("company_id") is None:
        return "null_company_id"

    amount = row.get("amount")
    if amount is None or not (AMOUNT_BOUNDS[0] <= amount <= AMOUNT_BOUNDS[1]):
        return "amount_out_of_range"

    if row.get("source_system") not in VALID_SOURCE_SYSTEMS:
        return "unknown_source_system"

    if row.get("event_ts") is None:
        return "null_event_ts"

    return None


def is_valid(row: dict) -> bool:
    return validate_row(row) is None
