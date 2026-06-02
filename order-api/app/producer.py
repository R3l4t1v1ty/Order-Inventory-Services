import json
import logging

from aiokafka import AIOKafkaProducer

logger = logging.getLogger(__name__)


class EventProducer:
    """
    Gets message from API and sends it to Kaffka
    """

    def __init__(self, bootstrap_servers: str):
        self._bootstrap_servers: str = bootstrap_servers
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            acks="all", # implied by enable_idempotence=True
            enable_idempotence=True,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

        await self._producer.start()
        logger.info("producer started (bootstrap=%s)", self._bootstrap_servers)

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            logger.info("producer stopped")

    async def publish(self, topic: str, key: str, value: dict, headers=None) -> None:
        if self._producer is None:
            raise RuntimeError("producer not started")
        kafka_headers = [(k, v.encode("utf-8")) for k, v in (headers or {}).items()]

        await self._producer.send_and_wait(
            topic, value=value, key=key.encode("utf-8"), headers=kafka_headers
        )

