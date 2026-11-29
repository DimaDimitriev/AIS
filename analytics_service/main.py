import asyncio
from contextlib import asynccontextmanager
import json
import logging
import os
from typing import Optional

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI

from common.consul import deregister_service, register_service

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [analytics-service] %(message)s",
)
logger = logging.getLogger("analytics-service")

PORT = int(os.environ.get("PORT", "8007"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "analytics-service")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "analytics")
SERVICE_ID = f"{SERVICE_NAME}-{SERVICE_HOST}-{PORT}"

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_ORDERS_TOPIC = os.environ.get("KAFKA_ORDERS_TOPIC", "orders-events")

# In-memory агрегация статистики из Kafka-событий
processed_event_ids: set[str] = set()
orders_projection: dict[str, dict] = {}


def apply_analytics_event(event: dict) -> None:
    event_id = event.get("eventId")
    if event_id and event_id in processed_event_ids:
        return
    if event_id:
        processed_event_ids.add(event_id)

    order_id = event.get("orderId")
    event_type = event.get("eventType")
    payload = event.get("payload", {})

    if not order_id:
        return

    if event_type == "OrderCreated":
        orders_projection[order_id] = {
            "orderId": order_id,
            "totalAmount": float(payload.get("totalAmount", 0.0)),
            "status": "PENDING",
            "paid": False,
        }
    elif event_type == "OrderPaid":
        order = orders_projection.setdefault(
            order_id,
            {"orderId": order_id, "totalAmount": 0.0, "status": "PENDING", "paid": False},
        )
        order["status"] = "PAID"
        order["paid"] = True
    elif event_type == "OrderConfirmed":
        order = orders_projection.setdefault(
            order_id,
            {"orderId": order_id, "totalAmount": 0.0, "status": "PENDING", "paid": False},
        )
        order["status"] = "CONFIRMED"
        order["paid"] = True
    elif event_type == "OrderCancelled":
        order = orders_projection.setdefault(
            order_id,
            {"orderId": order_id, "totalAmount": 0.0, "status": "PENDING", "paid": False},
        )
        order["status"] = "CANCELLED"
        order["paid"] = False

    logger.info("Analytics updated: orderId=%s eventType=%s", order_id, event_type)


async def run_kafka_consumer(stop_event: asyncio.Event) -> None:
    consumer: Optional[AIOKafkaConsumer] = None
    while not stop_event.is_set():
        try:
            consumer = AIOKafkaConsumer(
                KAFKA_ORDERS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id="analytics-service-group",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            await consumer.start()
            logger.info("Analytics subscribed to Kafka topic '%s'", KAFKA_ORDERS_TOPIC)

            async for msg in consumer:
                if stop_event.is_set():
                    break
                apply_analytics_event(msg.value)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Kafka consumer error (retrying in 3s): %s", exc)
            await asyncio.sleep(3)
        finally:
            if consumer:
                await consumer.stop()
                consumer = None


consumer_task: Optional[asyncio.Task] = None
stop_event = asyncio.Event()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global consumer_task
    consumer_task = asyncio.create_task(run_kafka_consumer(stop_event))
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
    title="Analytics Service",
    description="Микросервис аналитики заказов (Kafka consumer + CQRS Read aggregation)",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/analytics/summary")
def get_analytics_summary():
    total_orders = len(orders_projection)
    orders_by_status = {
        "PENDING": 0,
        "PAID": 0,
        "CONFIRMED": 0,
        "CANCELLED": 0,
    }
    total_paid_amount = 0.0
    total_all_amount = 0.0

    for order in orders_projection.values():
        status_val = order["status"]
        orders_by_status[status_val] = orders_by_status.get(status_val, 0) + 1
        amount = float(order.get("totalAmount", 0.0))
        total_all_amount += max(amount, 0.0)
        if order.get("paid"):
            total_paid_amount += max(amount, 0.0)

    average_order_amount = round(total_all_amount / total_orders, 2) if total_orders > 0 else 0.0

    return {
        "totalOrders": total_orders,
        "totalPaidAmount": round(total_paid_amount, 2),
        "ordersByStatus": orders_by_status,
        "averageOrderAmount": average_order_amount,
        "processedEvents": len(processed_event_ids),
    }


@app.get("/health")
def health():
    return {"status": "ok", "service": SERVICE_NAME}
