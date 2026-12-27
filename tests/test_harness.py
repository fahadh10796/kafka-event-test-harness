"""Unit tests for the harness, in in-memory mode (stdlib only).

Run from the project root:
    python3 -m unittest discover -s tests -v
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from harness.pipeline import (  # noqa: E402
    EventPipeline,
    assert_event_fields,
    make_event,
    wait_for_error,
    wait_for_event,
)
from harness.schema import validate_event  # noqa: E402


class PipelineTestCase(unittest.TestCase):
    def setUp(self):
        self.pipeline = EventPipeline().start()

    def tearDown(self):
        self.pipeline.stop()


class TestValidFlow(PipelineTestCase):
    def test_publish_consume_store_assert_enquiry(self):
        event = make_event(customer_id="cust-1001", amount=250.00)
        self.pipeline.publish(event)

        stored = wait_for_event(self.pipeline.store, event["event_id"], timeout=5.0)
        assert_event_fields(stored, event)

        response = self.pipeline.enquiry.get_event(event["event_id"])
        self.assertEqual(response["status"], 200)
        self.assertEqual(response["body"]["customer_id"], "cust-1001")
        self.assertEqual(response["body"]["amount"], 250.00)

    def test_enquiry_search_filters_by_customer_and_type(self):
        for event in (
            make_event(customer_id="cust-1", event_type="payment_received"),
            make_event(customer_id="cust-1", event_type="refund_issued"),
            make_event(customer_id="cust-2", event_type="payment_received"),
        ):
            self.pipeline.publish(event)
            wait_for_event(self.pipeline.store, event["event_id"], timeout=5.0)

        by_customer = self.pipeline.enquiry.search(customer_id="cust-1")
        self.assertEqual(by_customer["body"]["count"], 2)

        by_both = self.pipeline.enquiry.search(
            customer_id="cust-1", event_type="refund_issued"
        )
        self.assertEqual(by_both["body"]["count"], 1)
        self.assertEqual(by_both["body"]["results"][0]["event_type"], "refund_issued")

    def test_enquiry_unknown_event_returns_404(self):
        response = self.pipeline.enquiry.get_event("evt-nope")
        self.assertEqual(response["status"], 404)

    def test_duplicate_delivery_is_idempotent(self):
        event = make_event()
        self.pipeline.publish(event)
        wait_for_event(self.pipeline.store, event["event_id"], timeout=5.0)
        # Same event_id re-delivered with a different amount: first wins.
        self.pipeline.publish({**event, "amount": 1.00})
        # Negative assertion ("nothing changed") has nothing to poll
        # for, so give the consumer a brief window to process it.
        import time

        time.sleep(0.3)
        self.assertEqual(self.pipeline.store.count_events(), 1)
        self.assertEqual(
            self.pipeline.store.get_event(event["event_id"])["amount"],
            event["amount"],
        )


class TestBadEvents(PipelineTestCase):
    def test_invalid_currency_goes_to_error_store_with_reason(self):
        bad = make_event(currency="rupees")
        self.pipeline.publish(bad)

        error = wait_for_error(self.pipeline.store, bad["event_id"], timeout=5.0)
        self.assertIn("currency", error["reason"])
        self.assertIsNone(self.pipeline.store.get_event(bad["event_id"]))
        self.assertEqual(
            self.pipeline.enquiry.get_event(bad["event_id"])["status"], 404
        )

    def test_missing_field_goes_to_error_store(self):
        bad = make_event()
        del bad["amount"]
        self.pipeline.publish(bad)

        error = wait_for_error(self.pipeline.store, bad["event_id"], timeout=5.0)
        self.assertIn("missing required field: amount", error["reason"])


class TestPollingAndAssertions(PipelineTestCase):
    def test_wait_for_event_times_out_with_clear_message(self):
        with self.assertRaises(AssertionError) as ctx:
            wait_for_event(self.pipeline.store, "evt-never-arrives", timeout=0.3)
        self.assertIn("evt-never-arrives", str(ctx.exception))

    def test_field_assertion_reports_all_mismatches(self):
        event = make_event(amount=250.00, currency="INR")
        with self.assertRaises(AssertionError) as ctx:
            assert_event_fields(event, {**event, "amount": 1.00, "currency": "USD"})
        message = str(ctx.exception)
        self.assertIn("amount", message)
        self.assertIn("currency", message)


class TestSchema(unittest.TestCase):
    def test_valid_event_has_no_errors(self):
        self.assertEqual(validate_event(make_event()), [])

    def test_unknown_event_type_rejected(self):
        errors = validate_event(make_event(event_type="something_else"))
        self.assertTrue(any("event_type" in e for e in errors))

    def test_non_numeric_and_bool_amounts_rejected(self):
        self.assertTrue(validate_event({**make_event(), "amount": "250"}))
        self.assertTrue(validate_event({**make_event(), "amount": True}))

    def test_bad_timestamp_rejected(self):
        errors = validate_event({**make_event(), "occurred_at": "yesterday"})
        self.assertTrue(any("occurred_at" in e for e in errors))

    def test_non_dict_event_rejected(self):
        self.assertEqual(len(validate_event("not-an-event")), 1)


if __name__ == "__main__":
    unittest.main()
