"""The event pipeline plus the async verification helpers.

Flow: publish -> consume (background thread) -> schema-validate ->
store valid events / route bad events to the error store with a reason.

Verification is polling-based, never ``sleep``-based: every test event
carries a unique ``event_id`` and the assertion polls the store until
that exact event appears or a timeout expires. That is what makes the
same assertions safe against a real, asynchronous broker.
"""
from __future__ import annotations

import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from .bus import Consumer, InMemoryBroker, InMemoryConsumer, InMemoryProducer, Producer
from .enquiry import EnquiryAPI
from .schema import validate_event
from .store import EventStore

DEFAULT_TOPIC = "customer-events"


def make_event(
    customer_id: str = "cust-1001",
    event_type: str = "balance_adjustment",
    amount: float = 250.00,
    currency: str = "INR",
    event_id: str | None = None,
) -> dict[str, Any]:
    """Build a valid generic event with a unique id (test data factory)."""
    return {
        "event_id": event_id or f"evt-{uuid.uuid4().hex[:12]}",
        "customer_id": customer_id,
        "event_type": event_type,
        "amount": amount,
        "currency": currency,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }


class EventPipeline:
    """Wires producer -> consumer thread -> validate -> store/error store."""

    def __init__(
        self,
        producer: Producer | None = None,
        consumer: Consumer | None = None,
        store: EventStore | None = None,
        topic: str = DEFAULT_TOPIC,
    ) -> None:
        if producer is None and consumer is None:
            broker = InMemoryBroker()
            producer = InMemoryProducer(broker)
            consumer = InMemoryConsumer(broker, topic)
        elif producer is None or consumer is None:
            raise ValueError("Pass both producer and consumer, or neither.")
        self.producer = producer
        self.consumer = consumer
        self.store = store or EventStore()
        self.enquiry = EnquiryAPI(self.store)
        self.topic = topic
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # -- lifecycle ------------------------------------------------------
    def start(self) -> "EventPipeline":
        self._thread = threading.Thread(
            target=self._consume_loop, name="event-consumer", daemon=True
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        self.producer.close()
        self.consumer.close()

    def __enter__(self) -> "EventPipeline":
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()

    # -- producing / consuming ------------------------------------------
    def publish(self, event: dict[str, Any]) -> str:
        self.producer.publish(self.topic, event)
        return event.get("event_id", "")

    def _consume_loop(self) -> None:
        while not self._stop.is_set():
            event = self.consumer.poll(timeout=0.1)
            if event is not None:
                self.process(event)

    def process(self, event: Any) -> bool:
        """Validate one consumed event and route it. True if stored."""
        errors = validate_event(event)
        if errors:
            self.store.insert_error(event, reason="; ".join(errors))
            return False
        self.store.insert_event(event)
        return True


# ----------------------------------------------------------------------
# Polling assertions (the part a test actually calls)
# ----------------------------------------------------------------------
def wait_for_event(
    store: EventStore,
    event_id: str,
    timeout: float = 5.0,
    poll_interval: float = 0.05,
) -> dict[str, Any]:
    """Poll the store until ``event_id`` appears; raise on timeout."""
    deadline = time.monotonic() + timeout
    while True:
        event = store.get_event(event_id)
        if event is not None:
            return event
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"event {event_id} not in store after {timeout:.1f}s "
                f"(stored={store.count_events()}, errors={store.count_errors()})"
            )
        time.sleep(poll_interval)


def wait_for_error(
    store: EventStore,
    event_id: str,
    timeout: float = 5.0,
    poll_interval: float = 0.05,
) -> dict[str, Any]:
    """Poll the error store until ``event_id`` is rejected; raise on timeout."""
    deadline = time.monotonic() + timeout
    while True:
        errors = store.list_errors(event_id=event_id)
        if errors:
            return errors[0]
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"event {event_id} not in error store after {timeout:.1f}s"
            )
        time.sleep(poll_interval)


def assert_event_fields(
    actual: dict[str, Any], expected: dict[str, Any]
) -> None:
    """Field-level assertion: every expected field must match exactly.

    Reports all mismatches at once so one run shows the full diff.
    """
    mismatches = [
        f"{field}: expected {expected[field]!r}, got {actual.get(field)!r}"
        for field in expected
        if actual.get(field) != expected[field]
    ]
    if mismatches:
        raise AssertionError("field mismatches -> " + "; ".join(mismatches))
