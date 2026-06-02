"""
Kafka event templates for both order-api and inventory-service.
"""

from datetime import datetime, timezone
from enum import Enum
from uuid import uuid4

from pydantic import BaseModel, Field


class EventType(str, Enum):
    ORDER_CREATED = "OrderCreated"
    ORDER_RESERVED = "OrderReserved"
    ORDER_REJECTED = "OrderRejected"


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)

# base class for kafka events

class EventEnvelope(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: EventType
    occurred_at: datetime = Field(default_factory=_utcnow)
    correlation_id: str # id that follows one order from start to finish


# order-api

class OrderCreated(EventEnvelope):
    event_type: EventType = EventType.ORDER_CREATED
    order_id: str
    item_id: str
    quantity: int


# inventory-service

class OrderReserved(EventEnvelope):
    event_type: EventType = EventType.ORDER_RESERVED
    order_id: str
    item_id: str
    quantity: int
    remaining: int

class OrderRejected(EventEnvelope):
    event_type: EventType = EventType.ORDER_REJECTED
    order_id: str
    item_id: str
    quantity: int
    reason: str
