import logging
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, status

from app.config import settings
from app.logging_config import configure_logging
from app.producer import EventProducer
from shared.events import OrderCreated
from app.models import OrderRequest, OrderResponse

configure_logging()
logger = logging.getLogger(settings.app_name)

producer = EventProducer(settings.kafka_bootstrap_servers)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await producer.start()
    try:
        yield
    finally:
        await producer.stop()


app = FastAPI(title="Order API", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/orders", status_code=status.HTTP_202_ACCEPTED)
async def create_order(req: OrderRequest) -> OrderResponse:
    correlation_id = str(uuid.uuid4())

    event = OrderCreated(
        correlation_id=correlation_id,
        order_id=req.order_id,
        item_id=req.item_id,
        quantity=req.quantity,
    )

    await producer.publish(
        topic=settings.orders_topic,
        key=req.order_id,
        value=event.model_dump(mode="json"),
        headers={
            "correlation_id": correlation_id,
            "event_type": event.event_type.value,
        },
    )

    logger.info(
        "published OrderCreated",
        extra={
            "event": "order_published",
            "order_id": req.order_id,
            "correlation_id": correlation_id,
        },
    )

    return OrderResponse(order_id=req.order_id, correlation_id=correlation_id)
