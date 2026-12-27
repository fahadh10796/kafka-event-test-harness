"""Mock in-process enquiry API.

Stands in for the HTTP search API a support/operations user would call
to look up a customer's events. Same shape as a REST response
(status + body) so tests written against it read like API tests, but
no server or network is needed.
"""
from __future__ import annotations

from typing import Any

from .store import EventStore


class EnquiryAPI:
    def __init__(self, store: EventStore) -> None:
        self._store = store

    def get_event(self, event_id: str) -> dict[str, Any]:
        """GET /events/{event_id}"""
        event = self._store.get_event(event_id)
        if event is None:
            return {"status": 404, "body": {"error": f"event {event_id} not found"}}
        return {"status": 200, "body": event}

    def search(
        self,
        customer_id: str | None = None,
        event_type: str | None = None,
    ) -> dict[str, Any]:
        """GET /events?customer_id=...&event_type=..."""
        results = self._store.list_events(
            customer_id=customer_id, event_type=event_type
        )
        return {
            "status": 200,
            "body": {"count": len(results), "results": results},
        }
