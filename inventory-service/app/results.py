import json
import logging

from aiokafka import AIOKafkaProducer

from shared.events import OrderRejected, OrderReserved

logger = logging.getLogger(__name__)


class ResultPublisher:
    """
    Publishes outcome of reservation (OrderReserved or OrderRejected) to Kafka.
    """
    def __init__(self, bootstrap_servers: str, results_topic: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._topic = results_topic
        self._producer: AIOKafkaProducer | None = None


    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            acks="all",
            enable_idempotence=True,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        await self._producer.start()
        logger.info("result publisher started (topic=%s)", self._topic)


    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            logger.info("result publisher stopped")


    async def publish(self, event: OrderReserved | OrderRejected, correlation_id: str) -> None:
        if self._producer is None:
            raise RuntimeError("result publisher not started")

        await self._producer.send_and_wait(
            self._topic,
            value=event.model_dump(mode="json"),
            key=event.order_id.encode("utf-8"),
            headers=[
                ("correlation_id", (correlation_id or "").encode("utf-8")),
                ("event_type", event.event_type.encode("utf-8"))
            ]
        )
