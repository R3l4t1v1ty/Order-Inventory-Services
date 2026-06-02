"""Handler-level tests: the dedup + result-publishing integration point.

Exercises make_handler with a fake Kafka message, a real InventoryService and
IdempotencyStore, and a fake result publisher that records what was emitted.
"""

import asyncio
import json
from types import SimpleNamespace

import pytest

from app.errors import PoisonMessageError
from app.idempotency import IdempotencyStore
from app.inventory import InventoryService
from app.main import make_handler


class FakeResultPublisher:
    def __init__(self):
        self.published = []  # list of (event_type, order_id, remaining_or_reason)

    async def publish(self, event, correlation_id):
        detail = getattr(event, "remaining", None)
        if detail is None:
            detail = getattr(event, "reason", None)
        self.published.append((event.event_type, event.order_id, detail))


class FailingResultPublisher:
    async def publish(self, event, correlation_id):
        raise RuntimeError("kafka unavailable")


def _msg(order_id, item_id, quantity, correlation_id="c1"):
    payload = {
        "event_id": "e",
        "event_type": "OrderCreated",
        "occurred_at": "2024-01-01T00:00:00Z",
        "correlation_id": correlation_id,
        "order_id": order_id,
        "item_id": item_id,
        "quantity": quantity,
    }
    return SimpleNamespace(
        value=json.dumps(payload).encode("utf-8"),
        headers=[("correlation_id", correlation_id.encode("utf-8"))],
    )


def _handler(inv, dedup=None, results=None):
    return make_handler(
        inv,
        dedup or IdempotencyStore(),
        results or FakeResultPublisher(),
    )


def _run(coro):
    return asyncio.run(coro)


def test_redelivered_order_reserves_once():
    inv = InventoryService({"item-1": 10})
    results = FakeResultPublisher()
    handle = _handler(inv, results=results)

    _run(handle(_msg("1", "item-1", 3)))
    _run(handle(_msg("1", "item-1", 3)))  # redelivery of the same order

    assert inv.snapshot()["item-1"] == 7        # decremented exactly once
    assert len(results.published) == 1          # result emitted exactly once


def test_distinct_orders_both_reserve():
    inv = InventoryService({"item-1": 10})
    handle = _handler(inv)

    _run(handle(_msg("1", "item-1", 3)))
    _run(handle(_msg("2", "item-1", 2)))

    assert inv.snapshot()["item-1"] == 5


def test_conflicting_reuse_does_not_reserve_or_publish():
    inv = InventoryService({"item-1": 10})
    results = FakeResultPublisher()
    handle = _handler(inv, results=results)

    _run(handle(_msg("1", "item-1", 3)))   # first use of id "1"
    _run(handle(_msg("1", "item-1", 9)))   # same id, different qty -> conflict

    assert inv.snapshot()["item-1"] == 7   # only the first reservation
    assert len(results.published) == 1     # conflict did not publish


def test_successful_reservation_publishes_reserved_event():
    inv = InventoryService({"item-1": 10})
    results = FakeResultPublisher()
    handle = _handler(inv, results=results)

    _run(handle(_msg("1", "item-1", 4)))

    assert results.published == [("OrderReserved", "1", 6)]  # remaining = 6


def test_rejected_order_publishes_rejected_event():
    inv = InventoryService({"item-1": 1})
    results = FakeResultPublisher()
    handle = _handler(inv, results=results)

    _run(handle(_msg("1", "item-1", 5)))   # not enough stock

    assert len(results.published) == 1
    event_type, order_id, reason = results.published[0]
    assert event_type == "OrderRejected"
    assert order_id == "1"
    assert "insufficient" in reason
    assert inv.snapshot()["item-1"] == 1   # unchanged


def test_publish_failure_is_swallowed_state_committed():
    # Best-effort publishing: a publish failure must not raise (which would
    # trigger a retry that re-skips), and must not roll back committed state.
    inv = InventoryService({"item-1": 10})
    handle = _handler(inv, results=FailingResultPublisher())

    _run(handle(_msg("1", "item-1", 3)))   # should not raise

    assert inv.snapshot()["item-1"] == 7   # reservation still committed


def test_malformed_json_raises_poison():
    inv = InventoryService({"item-1": 10})
    handle = _handler(inv)
    bad = SimpleNamespace(value=b"this is not json", headers=[])

    with pytest.raises(PoisonMessageError):
        _run(handle(bad))
    assert inv.snapshot()["item-1"] == 10  # untouched


def test_schema_violation_raises_poison():
    inv = InventoryService({"item-1": 10})
    handle = _handler(inv)
    # Valid JSON, but missing required fields (order_id/item_id/quantity).
    bad = SimpleNamespace(
        value=json.dumps({"correlation_id": "c1"}).encode("utf-8"), headers=[]
    )

    with pytest.raises(PoisonMessageError):
        _run(handle(bad))
    assert inv.snapshot()["item-1"] == 10
