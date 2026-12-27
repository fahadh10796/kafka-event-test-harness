#!/usr/bin/env python3
"""Demo entry point: publish -> consume -> validate -> store -> assert
-> enquiry, plus one bad event routed to the error store.

Runs in in-memory mode by default (stdlib only, no broker needed):

    python3 main.py
    python3 -m harness
"""
from __future__ import annotations

from harness.pipeline import (
    EventPipeline,
    assert_event_fields,
    make_event,
    wait_for_error,
    wait_for_event,
)


def run_demo() -> int:
    print("Kafka Event Test Harness -- in-memory demo")
    print("=" * 52)

    with EventPipeline() as pipeline:
        good_events = [
            make_event(customer_id="cust-1001",
                       event_type="balance_adjustment", amount=250.00),
            make_event(customer_id="cust-1001",
                       event_type="payment_received", amount=999.50),
            make_event(customer_id="cust-2002",
                       event_type="refund_issued", amount=120.00,
                       currency="USD"),
        ]
        bad_event = make_event(customer_id="cust-3003", currency="rupees")

        for event in good_events:
            pipeline.publish(event)
            print(f"[publish] {event['event_id']}  {event['event_type']:<18} "
                  f"{event['customer_id']}  {event['amount']:.2f} {event['currency']}")
        pipeline.publish(bad_event)
        print(f"[publish] {bad_event['event_id']}  {bad_event['event_type']:<18} "
              f"{bad_event['customer_id']}  {bad_event['amount']:.2f} "
              f"{bad_event['currency']}  (invalid on purpose)")

        # Async verification: poll for each unique event_id, then assert
        # field-by-field against what was published.
        for event in good_events:
            stored = wait_for_event(pipeline.store, event["event_id"], timeout=5.0)
            assert_event_fields(stored, event)
            print(f"[stored ] {event['event_id']}  fields match published event")

        # Enquiry API check: a support user can find the customer's events.
        response = pipeline.enquiry.search(customer_id="cust-1001")
        assert response["status"] == 200, response
        found = response["body"]["count"]
        assert found == 2, f"expected 2 events for cust-1001, got {found}"
        print(f"[enquiry] search customer_id=cust-1001 -> 200, {found} events")

        single = pipeline.enquiry.get_event(good_events[0]["event_id"])
        assert single["status"] == 200, single
        missing = pipeline.enquiry.get_event("evt-does-not-exist")
        assert missing["status"] == 404, missing
        print("[enquiry] get by event_id -> 200; unknown id -> 404")

        # Bad event: rejected, kept in the error store with its reason.
        error = wait_for_error(pipeline.store, bad_event["event_id"], timeout=5.0)
        assert pipeline.store.get_event(bad_event["event_id"]) is None
        print(f"[error  ] {bad_event['event_id']}  rejected: {error['reason']}")

        print("-" * 52)
        print(f"stored={pipeline.store.count_events()}  "
              f"errors={pipeline.store.count_errors()}")
        print("PASS: publish -> consume -> validate -> store -> assert -> enquiry")
    return 0


if __name__ == "__main__":
    raise SystemExit(run_demo())
