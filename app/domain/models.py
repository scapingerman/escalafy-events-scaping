"""Domain models for the event ingestion pipeline.

These dataclasses represent core business entities. They have no dependencies
on HTTP frameworks, ORMs, or any infrastructure concern. The domain layer is
the most stable layer of the application — it changes only when the business
definition of an entity changes.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

EventType = Literal[
    "page_view",
    "add_to_cart",
    "checkout_start",
    "checkout_success",
]


@dataclass(frozen=True)
class Event:
    """A single behavioral event emitted by a customer on a store's website.

    Attributes:
        store_id: Identifier of the customer-store the event belongs to.
        event_type: Kind of behavior captured. One of the four supported types.
        session_id: Anonymous browser-scoped session identifier.
        timestamp: When the event occurred, with timezone info.
        user_ip: IP address of the visitor at the moment of the event.
        event_object_id: Context-dependent identifier:
            - For ``page_view``: the page path (e.g. "/products/electronics").
            - For ``add_to_cart``: the product id.
            - For ``checkout_start`` / ``checkout_success``: the checkout id.
    """

    store_id: str
    event_type: EventType
    session_id: str
    timestamp: datetime
    user_ip: str
    event_object_id: str

    def __post_init__(self) -> None:
        """Run lightweight invariants. Heavier validation lives at the API edge."""
        if not self.store_id:
            raise ValueError("store_id must not be empty")
        if not self.session_id:
            raise ValueError("session_id must not be empty")
        if not self.user_ip:
            raise ValueError("user_ip must not be empty")
        if not self.event_object_id:
            raise ValueError("event_object_id must not be empty")
        if self.timestamp.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")