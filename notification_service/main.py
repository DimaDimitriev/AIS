import asyncio
from contextlib import asynccontextmanager
import json
import logging
import os
from typing import Optional

import aio_pika
from fastapi import FastAPI

from common.consul import deregister_service, register_service

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [notification-service] %(message)s",
)
logger = logging.getLogger("notification-service")

PORT = int(os.environ.get("PORT", "8006"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "notification-service")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "notification")
SERVICE_ID = f"{SERVICE_NAME}-{SERVICE_HOST}-{PORT}"

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
MAX_RETRIES = int(os.environ.get("MAX_RETRIES", "3"))
EXCHANGE_NAME = "saga_events"

sent_notifications: list[dict] = []


async def dispatch_notification(event: dict) -> None:
    event_type = event.get("eventType")
    order_id = event.get("orderId")

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            if event.get("simulateMailFailure") and attempt == 1:
                raise RuntimeError("Mail gateway temporarily unavailable")

            if event_type == "PaymentCompleted":
                msg = (
                    f"Отправлено уведомление клиенту: заказ {order_id} успешно оплачен "
                    f"(transactionId={event.get('transactionId')})"
                )
            elif event_type == "OrderCancelled":
                msg = (
                    f"Отправлено уведомление клиенту: заказ {order_id} отменён "
                    f"(причина: {event.get('reason', 'N/A')})"
                )
            else:
                msg = f"Отправлено уведомление клиенту: событие {event_type} для заказа {order_id}"

            logger.info(msg)
            sent_notifications.append(
                {
                    "orderId": order_id,
                    "eventType": event_type,
                    "message": msg,
                }
            )
            return
        except Exception as exc:
            logger.warning(
                "Notification send attempt %d/%d failed for orderId=%s: %s",
                attempt,
                MAX_RETRIES,
                order_id,
                exc,
            )
            if attempt == MAX_RETRIES:
                raise
            await asyncio.sleep(0.5 * attempt)


async def run_rabbitmq_consumer(stop_event: asyncio.Event) -> None:
    connection = None
    while not stop_event.is_set():
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            channel = await connection.channel()
            await channel.set_qos(prefetch_count=10)

            exchange = await channel.declare_exchange(
                EXCHANGE_NAME,
                aio_pika.ExchangeType.TOPIC,
                durable=True,
            )
            queue = await channel.declare_queue("notification.events", durable=True)
            await queue.bind(exchange, routing_key="PaymentCompleted")
            await queue.bind(exchange, routing_key="OrderCancelled")

            logger.info("Subscribed to PaymentCompleted and OrderCancelled")

            async with queue.iterator() as queue_iter:
                async for message in queue_iter:
                    if stop_event.is_set():
                        break
                    async with message.process():
                        event = json.loads(message.body.decode("utf-8"))
                        await dispatch_notification(event)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("RabbitMQ consumer error (retrying in 3s): %s", exc)
            await asyncio.sleep(3)
        finally:
            if connection and not connection.is_closed:
                await connection.close()
                connection = None


consumer_task: Optional[asyncio.Task] = None
stop_event = asyncio.Event()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global consumer_task
    consumer_task = asyncio.create_task(run_rabbitmq_consumer(stop_event))
    await register_service(
        service_name=SERVICE_NAME,
        service_id=SERVICE_ID,
        address=SERVICE_HOST,
        port=PORT,
    )
    yield
    stop_event.set()
    if consumer_task:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
    await deregister_service(SERVICE_ID)


app = FastAPI(
    title="Notification Service",
    description="Микросервис уведомлений клиентов (RabbitMQ Saga consumer)",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/notifications")
def list_notifications():
    return {"count": len(sent_notifications), "items": sent_notifications[-50:]}


@app.get("/health")
def health():
    return {"status": "ok", "service": SERVICE_NAME}
