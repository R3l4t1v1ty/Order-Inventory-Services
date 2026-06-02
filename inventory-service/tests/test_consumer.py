"""Tests for InventoryConsumer.process_one — the retry/DLT orchestration.

Decoupled from Kafka: we build a consumer with a fake handler and a fake
dead-letter publisher, and drive process_one directly. base_delay=0 (and a
no-op sleep) keeps it instant.
"""

import asyncio
from types import SimpleNamespace

from app.consumer import InventoryConsumer
from app.errors import PoisonMessageError
from app.retry import RetryPolicy


class FakeDLT:
    def __init__(self):
        self.published = []

    async def publish(self, msg, *, reason, error, attempts):
        self.published.append(
            {"reason": reason, "error": error, "attempts": attempts}
        )


def _msg():
    return SimpleNamespace(
        value=b"{}", key=b"1", headers=[],
        topic="orders.created", partition=0, offset=42,
    )


async def _noop_sleep(_):
    return None


def _consumer(handler, dlt, max_attempts=3):
    return InventoryConsumer(
        bootstrap_servers="unused",
        topic="orders.created",
        group_id="test",
        handler=handler,
        dlt_publisher=dlt,
        retry_policy=RetryPolicy(max_attempts=max_attempts, base_delay=0, jitter=False),
        sleep=_noop_sleep,
    )


def test_success_first_try_no_dlt():
    calls = []

    async def handler(msg):
        calls.append(1)

    dlt = FakeDLT()
    asyncio.run(_consumer(handler, dlt).process_one(_msg()))

    assert len(calls) == 1
    assert dlt.published == []


def test_poison_goes_straight_to_dlt_without_retry():
    calls = []

    async def handler(msg):
        calls.append(1)
        raise PoisonMessageError("bad payload")

    dlt = FakeDLT()
    asyncio.run(_consumer(handler, dlt, max_attempts=3).process_one(_msg()))

    assert len(calls) == 1               # not retried
    assert len(dlt.published) == 1
    assert dlt.published[0]["reason"] == "poison"
    assert dlt.published[0]["attempts"] == 1


def test_transient_failure_retries_then_dead_letters():
    calls = []

    async def handler(msg):
        calls.append(1)
        raise RuntimeError("downstream unavailable")

    dlt = FakeDLT()
    asyncio.run(_consumer(handler, dlt, max_attempts=3).process_one(_msg()))

    assert len(calls) == 3               # tried max_attempts times
    assert len(dlt.published) == 1
    assert dlt.published[0]["reason"] == "retries-exhausted"
    assert dlt.published[0]["attempts"] == 3


def test_transient_failure_then_success_no_dlt():
    attempts = {"n": 0}

    async def handler(msg):
        attempts["n"] += 1
        if attempts["n"] < 2:
            raise RuntimeError("blip")

    dlt = FakeDLT()
    asyncio.run(_consumer(handler, dlt, max_attempts=3).process_one(_msg()))

    assert attempts["n"] == 2            # failed once, then succeeded
    assert dlt.published == []
