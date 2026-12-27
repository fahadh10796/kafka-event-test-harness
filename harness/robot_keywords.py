"""Robot Framework keyword library wrapping the same pipeline.

Robot Framework imports this file as a module library, so each public
function below becomes a keyword (``start_event_pipeline`` ->
``Start Event Pipeline``). The logic lives in ``EventFlowKeywords`` so
it can also be unit-tested / reused from plain Python.

Run (after ``pip install robotframework``)::

    robot tests/robot/event_flow.robot
"""
from __future__ import annotations

import sys
from pathlib import Path

# Make the harness package importable when Robot loads this file by path.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from harness.pipeline import (  # noqa: E402
    EventPipeline,
    assert_event_fields,
    make_event,
    wait_for_error,
    wait_for_event,
)

ROBOT_LIBRARY_SCOPE = "GLOBAL"


class EventFlowKeywords:
    def __init__(self) -> None:
        self.pipeline: EventPipeline | None = None
        self.last_event: dict | None = None

    # -- setup / teardown ------------------------------------------------
    def start_event_pipeline(self) -> None:
        self.pipeline = EventPipeline().start()

    def stop_event_pipeline(self) -> None:
        if self.pipeline is not None:
            self.pipeline.stop()
            self.pipeline = None

    # -- publishing --------------------------------------------------------
    def publish_valid_event(
        self,
        customer_id: str = "cust-1001",
        event_type: str = "balance_adjustment",
        amount: float = 250.00,
        currency: str = "INR",
    ) -> str:
        """Publish a valid event; returns its unique event_id."""
        assert self.pipeline is not None, "pipeline not started"
        self.last_event = make_event(
            customer_id=customer_id,
            event_type=event_type,
            amount=float(amount),
            currency=currency,
        )
        return self.pipeline.publish(self.last_event)

    def publish_invalid_event(self, customer_id: str = "cust-1001") -> str:
        """Publish an event with an invalid currency; returns its id."""
        assert self.pipeline is not None, "pipeline not started"
        self.last_event = make_event(customer_id=customer_id, currency="rupees")
        return self.pipeline.publish(self.last_event)

    # -- assertions --------------------------------------------------------
    def event_should_be_stored(self, event_id: str, timeout: float = 5.0) -> None:
        assert self.pipeline is not None and self.last_event is not None
        stored = wait_for_event(self.pipeline.store, event_id, timeout=float(timeout))
        assert_event_fields(stored, self.last_event)

    def enquiry_should_return_event(self, event_id: str) -> None:
        assert self.pipeline is not None
        response = self.pipeline.enquiry.get_event(event_id)
        if response["status"] != 200:
            raise AssertionError(f"enquiry returned {response['status']}: {response['body']}")
        if response["body"]["event_id"] != event_id:
            raise AssertionError(f"enquiry returned wrong event: {response['body']}")

    def bad_event_should_be_in_error_store(self, event_id: str) -> None:
        assert self.pipeline is not None
        error = wait_for_error(self.pipeline.store, event_id)
        if "currency" not in error["reason"]:
            raise AssertionError(f"unexpected rejection reason: {error['reason']}")


# Module-level keyword functions (what Robot Framework actually calls).
_keywords = EventFlowKeywords()


def start_event_pipeline() -> None:
    _keywords.start_event_pipeline()


def stop_event_pipeline() -> None:
    _keywords.stop_event_pipeline()


def publish_valid_event(customer_id="cust-1001", event_type="balance_adjustment",
                        amount=250.00, currency="INR") -> str:
    return _keywords.publish_valid_event(customer_id, event_type, amount, currency)


def publish_invalid_event(customer_id="cust-1001") -> str:
    return _keywords.publish_invalid_event(customer_id)


def event_should_be_stored(event_id, timeout=5.0) -> None:
    _keywords.event_should_be_stored(event_id, timeout)


def enquiry_should_return_event(event_id) -> None:
    _keywords.enquiry_should_return_event(event_id)


def bad_event_should_be_in_error_store(event_id) -> None:
    _keywords.bad_event_should_be_in_error_store(event_id)
