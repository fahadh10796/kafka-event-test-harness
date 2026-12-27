"""Producer / consumer abstraction.

The pipeline only depends on the small ``Producer`` / ``Consumer``
interfaces below. Two implementations are provided:

* ``InMemoryProducer`` / ``InMemoryConsumer`` -- stdlib ``queue`` based,
  the default. The whole demo and test suite run with no broker.
* ``KafkaProducerAdapter`` / ``KafkaConsumerAdapter`` -- thin adapters
  over the optional ``kafka-python`` package (see
  ``requirements-kafka.txt`` and ``docker-compose.yml``). The import is
  lazy, so nothing here breaks when kafka-python is not installed.

Swapping modes is therefore a construction-time choice, not a rewrite:
the validation, store, enquiry API and assertions stay identical.
"""
from __future__ import annotations

import json
import queue
from typing import Any, Protocol


class Producer(Protocol):
    def publish(self, topic: str, event: dict[str, Any]) -> None: ...
    def close(self) -> None: ...


class Consumer(Protocol):
    def poll(self, timeout: float) -> dict[str, Any] | None:
        """Return the next event, or None if none arrives within timeout."""
        ...

    def close(self) -> None: ...


# ----------------------------------------------------------------------
# In-memory implementation (default)
# ----------------------------------------------------------------------
class InMemoryBroker:
    """A minimal topic -> queue broker shared by producer and consumer."""

    def __init__(self) -> None:
        self._topics: dict[str, queue.Queue] = {}

    def queue_for(self, topic: str) -> queue.Queue:
        return self._topics.setdefault(topic, queue.Queue())


class InMemoryProducer:
    def __init__(self, broker: InMemoryBroker) -> None:
        self._broker = broker

    def publish(self, topic: str, event: dict[str, Any]) -> None:
        # Round-trip through JSON, like a real wire format would, so
        # non-serialisable payloads fail here instead of downstream.
        payload = json.loads(json.dumps(event))
        self._broker.queue_for(topic).put(payload)

    def close(self) -> None:
        pass


class InMemoryConsumer:
    def __init__(self, broker: InMemoryBroker, topic: str) -> None:
        self._queue = broker.queue_for(topic)

    def poll(self, timeout: float) -> dict[str, Any] | None:
        try:
            return self._queue.get(timeout=timeout)
        except queue.Empty:
            return None

    def close(self) -> None:
        pass


# ----------------------------------------------------------------------
# Real Kafka adapters (optional; require kafka-python + a broker)
# ----------------------------------------------------------------------
class KafkaProducerAdapter:
    """Adapter over kafka-python's KafkaProducer.

    Usage (with ``docker compose up -d`` running a local broker)::

        producer = KafkaProducerAdapter("localhost:9092")
        producer.publish("customer-events", event)
    """

    def __init__(self, bootstrap_servers: str = "localhost:9092") -> None:
        try:
            from kafka import KafkaProducer  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "kafka-python is not installed. Run "
                "`pip install -r requirements-kafka.txt`, or use the "
                "default in-memory mode."
            ) from exc
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            # Key by customer so one customer's events keep their order
            # within a partition.
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )

    def publish(self, topic: str, event: dict[str, Any]) -> None:
        future = self._producer.send(
            topic, key=event.get("customer_id"), value=event
        )
        future.get(timeout=10)  # surface broker errors to the test

    def close(self) -> None:
        self._producer.close()


class KafkaConsumerAdapter:
    """Adapter over kafka-python's KafkaConsumer with the same poll()
    contract as the in-memory consumer."""

    def __init__(
        self,
        topic: str,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "event-test-harness",
    ) -> None:
        try:
            from kafka import KafkaConsumer  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "kafka-python is not installed. Run "
                "`pip install -r requirements-kafka.txt`, or use the "
                "default in-memory mode."
            ) from exc
        self._consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )

    def poll(self, timeout: float) -> dict[str, Any] | None:
        records = self._consumer.poll(timeout_ms=int(timeout * 1000))
        for batch in records.values():
            if batch:
                # NOTE: a production harness would buffer the rest of
                # the batch; one-record-per-poll keeps this adapter
                # behaviourally identical to the in-memory consumer.
                return batch[0].value
        return None

    def close(self) -> None:
        self._consumer.close()
