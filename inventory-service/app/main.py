import asyncio
import logging
import signal

from aiokafka import ConsumerRecord
from pydantic import ValidationError
from typing import Awaitable, Callable

from app.config import settings
from app.consumer import InventoryConsumer
from app.dlt import DeadLetterPublisher
from app.errors import PoisonMessageError
from app.idempotency import DedupVerdict, IdempotencyStore
from app.inventory import InventoryService
from app.logging_config import configure_logging
from app.results import ResultPublisher
from app.retry import RetryPolicy
from shared.events import OrderCreated, OrderRejected, OrderReserved

configure_logging()
logger = logging.getLogger(settings.app_name)

INITIAL_STOCK = {
    "item-1": 10,
    "item-2": 5,
    "item-3": 0,
}


def _header(msg: ConsumerRecord, name: str) -> str | None:
    for key, value in msg.headers or []:
        if key == name:
            return value.decode("utf-8")
    return None


def make_handler(inventory: InventoryService, dedup: IdempotencyStore,
                 results: ResultPublisher)-> Callable[[ConsumerRecord], Awaitable[None]]:
    """
    Method that creates handle for processing ConsumerRecords read by InventoryConsumer.
    """

    async def handle(msg: ConsumerRecord) -> None:
        # Unexpected content of ConsumerRecord
        try:
            event = OrderCreated.model_validate_json(msg.value)
        except ValidationError as exc:
            raise PoisonMessageError(f"schema validation failed: {exc}") from exc

        correlation_id = _header(msg, "correlation_id") or event.correlation_id
        order_id, item_id, quantity = event.order_id, event.item_id, event.quantity

        # only item_id and quantity are important
        fingerprint = IdempotencyStore.fingerprint(
            {"item_id": item_id, "quantity": quantity}
        )
        check = dedup.check(order_id, fingerprint)

        if check.verdict is DedupVerdict.DUPLICATE:
            # Same order_id and content
            logger.info(
                "duplicate order ignored",
                extra={
                    "event": "duplicate",
                    "order_id": order_id,
                    "previous_outcome": check.previous_result,
                    "correlation_id": correlation_id,
                },
            )
            return

        if check.verdict is DedupVerdict.CONFLICT:
            # Same order_id, but content is different
            logger.warning(
                "order id reused with different payload; ignoring",
                extra={
                    "event": "conflict",
                    "order_id": order_id,
                    "previous_outcome": check.previous_result,
                    "correlation_id": correlation_id,
                },
            )
            return

        # reservation
        result = inventory.reserve(item_id, quantity)
        outcome = "RESERVED" if result.success else "REJECTED"
        dedup.record(order_id, fingerprint, outcome)

        if result.success:
            logger.info(
                "order reserved",
                extra={
                    "event": "reserved",
                    "order_id": order_id,
                    "item_id": item_id,
                    "quantity": quantity,
                    "remaining": result.remaining,
                    "correlation_id": correlation_id,
                },
            )
            result_event: OrderReserved | OrderRejected = OrderReserved(
                correlation_id=correlation_id,
                order_id=order_id,
                item_id=item_id,
                quantity=quantity,
                remaining=result.remaining,
            )
        else:
            logger.info(
                "order rejected",
                extra={
                    "event": "rejected",
                    "order_id": order_id,
                    "item_id": item_id,
                    "quantity": quantity,
                    "reason": result.reason,
                    "correlation_id": correlation_id,
                },
            )
            result_event: OrderReserved | OrderRejected = OrderRejected(
                correlation_id=correlation_id,
                order_id=order_id,
                item_id=item_id,
                quantity=quantity,
                reason=result.reason,
            )

        # result of order published to kafka
        try:
            await results.publish(result_event, correlation_id)
        except Exception:
            logger.error(
                "failed to publish result; state committed, event not published",
                extra={
                    "event": "result_publish_failed",
                    "order_id": order_id,
                    "correlation_id": correlation_id,
                },
            )

    return handle


async def main() -> None:
    inventory = InventoryService(INITIAL_STOCK)
    dedup = IdempotencyStore()
    dlt = DeadLetterPublisher(settings.kafka_bootstrap_servers, settings.dlt_topic)
    results = ResultPublisher(
        settings.kafka_bootstrap_servers, settings.results_topic
    )
    retry_policy = RetryPolicy(
        max_attempts=settings.retry_max_attempts,
        base_delay=settings.retry_base_delay,
        max_delay=settings.retry_max_delay,
    )
    consumer = InventoryConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.orders_topic,
        group_id=settings.consumer_group,
        handler=make_handler(inventory, dedup, results),
        dlt_publisher=dlt,
        retry_policy=retry_policy,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    await dlt.start()
    await results.start()
    await consumer.start()

    # main loop
    consume_task = asyncio.create_task(consumer.run())

    done, _ = await asyncio.wait(
        {consume_task, asyncio.create_task(stop_event.wait())},
        return_when=asyncio.FIRST_COMPLETED,
    )

    logger.info("shutting down")
    consume_task.cancel()
    try:
        await consume_task
    except asyncio.CancelledError:
        pass
    await consumer.stop()
    await results.stop()
    await dlt.stop()


if __name__ == "__main__":
    asyncio.run(main())
