"""Schema validation for generic customer events.

Stdlib only. Validation is deliberately explicit (no external schema
library) so every failure reason is readable in a test report.
"""
from __future__ import annotations

from datetime import datetime

ALLOWED_EVENT_TYPES = {"balance_adjustment", "payment_received", "refund_issued"}

REQUIRED_FIELDS = (
    "event_id",
    "customer_id",
    "event_type",
    "amount",
    "currency",
    "occurred_at",
)


def validate_event(event: object) -> list[str]:
    """Return a list of validation errors; an empty list means valid."""
    errors: list[str] = []

    if not isinstance(event, dict):
        return [f"event must be an object/dict, got {type(event).__name__}"]

    for field in REQUIRED_FIELDS:
        if field not in event or event[field] in (None, ""):
            errors.append(f"missing required field: {field}")

    # Only check the shape of fields that are present, so one bad event
    # reports all of its problems at once instead of failing fast.
    event_id = event.get("event_id")
    if event_id is not None and not isinstance(event_id, str):
        errors.append("event_id must be a string")

    customer_id = event.get("customer_id")
    if customer_id is not None and not isinstance(customer_id, str):
        errors.append("customer_id must be a string")

    event_type = event.get("event_type")
    if event_type is not None and event_type not in ALLOWED_EVENT_TYPES:
        errors.append(
            f"event_type must be one of {sorted(ALLOWED_EVENT_TYPES)}, "
            f"got {event_type!r}"
        )

    amount = event.get("amount")
    if amount is not None:
        # bool is a subclass of int in Python -- reject it explicitly.
        if isinstance(amount, bool) or not isinstance(amount, (int, float)):
            errors.append(f"amount must be a number, got {amount!r}")
        elif amount == 0:
            errors.append("amount must not be zero")

    currency = event.get("currency")
    if currency is not None:
        if not (
            isinstance(currency, str)
            and len(currency) == 3
            and currency.isalpha()
            and currency.isupper()
        ):
            errors.append(
                f"currency must be a 3-letter uppercase code, got {currency!r}"
            )

    occurred_at = event.get("occurred_at")
    if occurred_at is not None:
        if not isinstance(occurred_at, str):
            errors.append("occurred_at must be an ISO-8601 string")
        else:
            try:
                # Accept a trailing 'Z' (UTC) as well as explicit offsets.
                datetime.fromisoformat(occurred_at.replace("Z", "+00:00"))
            except ValueError:
                errors.append(
                    f"occurred_at must be ISO-8601, got {occurred_at!r}"
                )

    return errors
