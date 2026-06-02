import logging

from aiokafka import AIOKafkaProducer, ConsumerRecord

logger = logging.getLogger(__name__)


class DeadLetterPublisher:
    """
    Dead-letter publisher for messages that can't be processed.
    Publishes very detailed message to Kafka topic.
    """
    def __init__(self, bootstrap_servers: str, dlt_topic: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._dlt_topic = dlt_topic
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        # No value_serializer: we forward the original raw bytes unchanged.
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            acks="all",
            enable_idempotence=True
        )
        await self._producer.start()
        logger.info("dead-letter publisher started (topic=%s)", self._dlt_topic)

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            logger.info("dead-letter publisher stopped")

    async def publish(self, msg: ConsumerRecord, *, reason: str, error: str, attempts: int) -> None:
        if self._producer is None:
            raise RuntimeError("dead-letter publisher not started")

        # Preserve original headers (incl. correlation_id), then append context.
        headers = list(msg.headers or [])
        headers += [
            ("dlt.reason", reason.encode("utf-8")),
            ("dlt.error", (error or "")[:512].encode("utf-8")),
            ("dlt.attempts", str(attempts).encode("utf-8")),
            ("dlt.origin-topic", (msg.topic or "").encode("utf-8")),
            ("dlt.origin-partition", str(msg.partition).encode("utf-8")),
            ("dlt.origin-offset", str(msg.offset).encode("utf-8")),
        ]
        await self._producer.send_and_wait(
            self._dlt_topic, value=msg.value, key=msg.key, headers=headers
        )
        logger.warning(
            "dead-lettered offset=%s reason=%s attempts=%s",
            msg.offset, reason, attempts,
        )
