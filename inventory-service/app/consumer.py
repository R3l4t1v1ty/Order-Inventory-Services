import asyncio
import logging
from typing import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, ConsumerRecord

from app.dlt import DeadLetterPublisher
from app.errors import PoisonMessageError
from app.retry import RetryPolicy

logger = logging.getLogger(__name__)


class InventoryConsumer:
    """
    Kafka Consumer that reads and processes messages that order-api sent to kafka
    """

    def __init__(self,bootstrap_servers: str, topic: str, group_id: str, handler: Callable[[ConsumerRecord], Awaitable[None]],
        dlt_publisher: DeadLetterPublisher, retry_policy: RetryPolicy, sleep: Callable[[float], Awaitable[None]] = asyncio.sleep):
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._group_id = group_id
        self._handler = handler
        self._dlt = dlt_publisher
        self._retry = retry_policy
        self._sleep = sleep
        self._consumer: AIOKafkaConsumer | None = None


    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            self._topic,
            bootstrap_servers=self._bootstrap_servers,
            group_id=self._group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await self._consumer.start()
        logger.info(f"consumer started (topic={self._topic} group={self._group_id})")


    async def run(self) -> None:
        assert self._consumer is not None
        async for msg in self._consumer:
            # process_one never raises for handler failures — it always reaches
            # a terminal state (success or DLT), so it's safe to commit here.
            await self.process_one(msg)
            await self._consumer.commit()


    async def process_one(self, msg: ConsumerRecord) -> None:
        for attempt in range(1, self._retry.max_attempts + 1):
            try:
                await self._handler(msg)
                return  # success
            except PoisonMessageError as exc:
                # Non-retriable: straight to the DLT.
                await self._dlt.publish(
                    msg, reason="poison", error=str(exc), attempts=attempt
                )
                return
            except Exception as exc:  # noqa: BLE001 - treat as transient
                if attempt >= self._retry.max_attempts:
                    await self._dlt.publish(
                        msg,
                        reason="retries-exhausted",
                        error=str(exc),
                        attempts=attempt,
                    )
                    return
                delay = self._retry.compute_delay(attempt)
                logger.warning(
                    f"handler failed (attempt {attempt}/{self._retry.max_attempts}), "
                    f"retrying in {delay:.2f}:{exc}"
                )
                await self._sleep(delay)


    async def stop(self) -> None:
        if self._consumer is not None:
            await self._consumer.stop()
            logger.info("consumer stopped")
