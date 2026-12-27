"""Kafka event test harness (sanitised, generic demo project)."""

from .bus import (
    InMemoryBroker,
    InMemoryConsumer,
    InMemoryProducer,
    KafkaConsumerAdapter,
    KafkaProducerAdapter,
)
from .enquiry import EnquiryAPI
from .pipeline import (
    EventPipeline,
    assert_event_fields,
    make_event,
    wait_for_error,
    wait_for_event,
)
from .schema import validate_event
from .store import EventStore

__all__ = [
    "EnquiryAPI",
    "EventPipeline",
    "EventStore",
    "InMemoryBroker",
    "InMemoryConsumer",
    "InMemoryProducer",
    "KafkaConsumerAdapter",
    "KafkaProducerAdapter",
    "assert_event_fields",
    "make_event",
    "validate_event",
    "wait_for_error",
    "wait_for_event",
]
