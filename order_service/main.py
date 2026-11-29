import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import logging
import os
from typing import Optional
import uuid

import aio_pika
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, status
from fastapi.responses import JSONResponse
import grpc
import httpx
import pybreaker
from pydantic import BaseModel, Field

import payment_pb2
import payment_pb2_grpc
from common.config import get_runtime_secret
from common.consul import deregister_service, register_service

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [order-service] %(message)s",
)
logger = logging.getLogger("order-service")

PORT = int(os.environ.get("PORT", "8004"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "order-service")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "order")
SERVICE_ID = f"{SERVICE_NAME}-{SERVICE_HOST}-{PORT}"

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_ORDERS_TOPIC = os.environ.get("KAFKA_ORDERS_TOPIC", "orders-events")
GRPC_PAYMENT_TARGET = os.environ.get("GRPC_PAYMENT_TARGET", "payment:50051")
CATALOG_LB_URL = os.environ.get("CATALOG_LB_URL", "http://nginx:8081")
INTERNAL_SERVICE_TOKEN = get_runtime_secret("INTERNAL_SERVICE_TOKEN", fallback_random=False)

CB_FAIL_MAX = int(os.environ.get("CB_FAIL_MAX", "3"))
CB_RESET_TIMEOUT = int(os.environ.get("CB_RESET_TIMEOUT", "10"))
GRPC_TIMEOUT_SECONDS = float(os.environ.get("GRPC_TIMEOUT_SECONDS", "3.0"))

SAGA_EXCHANGE = "saga_events"

# ==============================================================================
# Lab 6: Event Store (Write Side) и отдельная Read-модель (Read Side)
# Состояние заказа НЕ хранится как отдельная сущность на Write Side!
# ==============================================================================
event_store: list[dict] = []
read_orders: dict[str, dict] = {}
processed_read_events: set[str] = set()
event_store_lock = asyncio.Lock()

# ==============================================================================
# Lab 5: Circuit Breaker для gRPC-вызовов PaymentService
# ==============================================================================
class LoggingCircuitBreakerListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        logger.warning(
            "[%s] Circuit Breaker STATE TRANSITION: %s -> %s",
            datetime.now(timezone.utc).isoformat(),
            old_state.name.upper(),
            new_state.name.upper(),
        )

    def failure(self, cb, exc):
        logger.warning(
            "[%s] Circuit Breaker recorded failure (%d/%d): %s",
            datetime.now(timezone.utc).isoformat(),
            cb.fail_counter,
            cb.fail_max,
            exc,
        )

    def success(self, cb):
        logger.info(
            "[%s] Circuit Breaker recorded success (state=%s)",
            datetime.now(timezone.utc).isoformat(),
            cb.current_state.upper(),
        )


payment_breaker = pybreaker.CircuitBreaker(
    fail_max=CB_FAIL_MAX,
    reset_timeout=CB_RESET_TIMEOUT,
    listeners=[LoggingCircuitBreakerListener()],
    name="payment-grpc-cb",
)


def _invoke_grpc_check_payment(order_id: str, amount: float, simulate_failure: bool) -> dict:
    with grpc.insecure_channel(GRPC_PAYMENT_TARGET) as channel:
        stub = payment_pb2_grpc.PaymentServiceStub(channel)
        req = payment_pb2.PaymentRequest(
            order_id=order_id,
            amount=amount,
            simulate_failure=simulate_failure,
        )
        resp = stub.CheckPaymentStatus(req, timeout=GRPC_TIMEOUT_SECONDS)
        return {
            "transaction_id": resp.transaction_id,
            "status": resp.status,
            "message": resp.message,
        }


def payment_fallback(order_id: str) -> dict:
    return {
        "order_id": order_id,
        "transaction_id": "fallback-tx",
        "status": "PROCESSING",
        "message": "Платежная система временно недоступна, попробуйте позже",
        "circuit_state": payment_breaker.current_state,
        "fallback": True,
    }


# ==============================================================================
# Lab 6: Rehydration (восстановление состояния заказа из потока событий)
# ==============================================================================
def apply_event(state: Optional[dict], event: dict) -> dict:
    event_type = event["eventType"]
    payload = event["payload"]
    ts = event["timestamp"]
    version = event["version"]

    if event_type == "OrderCreated":
        return {
            "id": event["orderId"],
            "orderId": event["orderId"],
            "userId": payload["userId"],
            "items": payload.get("items", []),
            "totalAmount": float(payload.get("totalAmount", 0.0)),
            "status": "PENDING",
            "createdAt": payload.get("createdAt", ts),
            "updatedAt": ts,
            "version": version,
            "transactionId": None,
            "cancelReason": None,
        }

    if state is None:
        raise ValueError(f"Cannot apply {event_type} to non-existent order {event['orderId']}")

    updated = dict(state)
    updated["updatedAt"] = ts
    updated["version"] = version

    if event_type == "OrderPaid":
        updated["status"] = "PAID"
        updated["transactionId"] = payload.get("transactionId")
    elif event_type == "OrderConfirmed":
        updated["status"] = "CONFIRMED"
        updated["transactionId"] = payload.get("transactionId")
    elif event_type == "OrderCancelled":
        updated["status"] = "CANCELLED"
        updated["cancelReason"] = payload.get("reason")

    return updated


def rehydrate_order(events: list[dict]) -> Optional[dict]:
    state: Optional[dict] = None
    for event in sorted(events, key=lambda item: item["version"]):
        state = apply_event(state, event)
    return state


def get_order_events(order_id: str) -> list[dict]:
    return [ev for ev in event_store if ev["orderId"] == order_id]


def apply_read_model_event(event: dict) -> None:
    event_id = event.get("eventId")
    if event_id in processed_read_events:
        return
    processed_read_events.add(event_id)

    order_id = event["orderId"]
    current = read_orders.get(order_id)
    read_orders[order_id] = apply_event(current, event)
    logger.info(
        "Read Model projected: orderId=%s eventType=%s status=%s",
        order_id,
        event["eventType"],
        read_orders[order_id]["status"],
    )


# ==============================================================================
# Messaging Clients (Kafka Producer & RabbitMQ Publisher)
# ==============================================================================
kafka_producer: Optional[AIOKafkaProducer] = None
rmq_connection: Optional[aio_pika.abc.AbstractRobustConnection] = None
rmq_channel: Optional[aio_pika.abc.AbstractChannel] = None
rmq_exchange: Optional[aio_pika.abc.AbstractExchange] = None


async def publish_kafka_event(event: dict) -> None:
    if not kafka_producer:
        logger.warning("Kafka producer not ready; skipping event %s", event["eventId"])
        return
    await kafka_producer.send_and_wait(
        KAFKA_ORDERS_TOPIC,
        key=event["orderId"].encode("utf-8"),
        value=event,
    )
    logger.info(
        "Published to Kafka '%s': orderId=%s eventType=%s version=%d",
        KAFKA_ORDERS_TOPIC,
        event["orderId"],
        event["eventType"],
        event["version"],
    )


async def publish_saga_event(routing_key: str, payload: dict) -> None:
    global rmq_connection, rmq_channel, rmq_exchange
    if not rmq_exchange or rmq_channel is None or rmq_channel.is_closed:
        rmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
        rmq_channel = await rmq_connection.channel()
        rmq_exchange = await rmq_channel.declare_exchange(
            SAGA_EXCHANGE,
            aio_pika.ExchangeType.TOPIC,
            durable=True,
        )

    await rmq_exchange.publish(
        aio_pika.Message(
            body=json.dumps(payload).encode("utf-8"),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        ),
        routing_key=routing_key,
    )
    logger.info("Published to RabbitMQ '%s': orderId=%s", routing_key, payload.get("orderId"))


async def append_and_publish_event(order_id: str, event_type: str, payload: dict) -> dict:
    existing_events = get_order_events(order_id)
    next_version = (existing_events[-1]["version"] + 1) if existing_events else 1
    event = {
        "eventId": str(uuid.uuid4()),
        "orderId": order_id,
        "eventType": event_type,
        "payload": payload,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "version": next_version,
    }
    event_store.append(event)
    logger.info(
        "Saved to Event Store: orderId=%s eventType=%s version=%d",
        order_id,
        event_type,
        next_version,
    )
    await publish_kafka_event(event)
    return event


async def run_kafka_read_consumer(stop_event: asyncio.Event) -> None:
    consumer: Optional[AIOKafkaConsumer] = None
    while not stop_event.is_set():
        try:
            consumer = AIOKafkaConsumer(
                KAFKA_ORDERS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id="order-read-model-group",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            await consumer.start()
            logger.info("Read-model Kafka consumer started on '%s'", KAFKA_ORDERS_TOPIC)
            async for msg in consumer:
                if stop_event.is_set():
                    break
                apply_read_model_event(msg.value)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Kafka read consumer error (retrying in 3s): %s", exc)
            await asyncio.sleep(3)
        finally:
            if consumer:
                await consumer.stop()
                consumer = None


async def run_saga_consumer(stop_event: asyncio.Event) -> None:
    connection = None
    while not stop_event.is_set():
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            channel = await connection.channel()
            await channel.set_qos(prefetch_count=10)

            exchange = await channel.declare_exchange(
                SAGA_EXCHANGE,
                aio_pika.ExchangeType.TOPIC,
                durable=True,
            )
            queue = await channel.declare_queue("order.payment_responses", durable=True)
            await queue.bind(exchange, routing_key="PaymentCompleted")
            await queue.bind(exchange, routing_key="PaymentFailed")

            logger.info("Order Saga consumer subscribed to PaymentCompleted & PaymentFailed")

            async with queue.iterator() as queue_iter:
                async for message in queue_iter:
                    if stop_event.is_set():
                        break
                    async with message.process():
                        data = json.loads(message.body.decode("utf-8"))
                        event_type = data.get("eventType")
                        order_id = data.get("orderId")

                        async with event_store_lock:
                            events = get_order_events(order_id)
                            current = rehydrate_order(events)
                            if not current:
                                logger.warning("Saga received %s for unknown orderId=%s", event_type, order_id)
                                continue

                            if event_type == "PaymentCompleted":
                                # Идемпотентность: повторная обработка не меняет статус
                                if current["status"] in {"CONFIRMED", "PAID", "CANCELLED"}:
                                    logger.info(
                                        "Idempotent skip PaymentCompleted for orderId=%s (status=%s)",
                                        order_id,
                                        current["status"],
                                    )
                                    continue

                                await append_and_publish_event(
                                    order_id,
                                    "OrderConfirmed",
                                    {"transactionId": data.get("transactionId")},
                                )

                            elif event_type == "PaymentFailed":
                                if current["status"] == "CANCELLED":
                                    logger.info(
                                        "Idempotent skip PaymentFailed for orderId=%s (already CANCELLED)",
                                        order_id,
                                    )
                                    continue

                                reason = data.get("reason", "Payment failed")
                                await append_and_publish_event(
                                    order_id,
                                    "OrderCancelled",
                                    {"reason": reason},
                                )
                                await publish_saga_event(
                                    "OrderCancelled",
                                    {
                                        "eventType": "OrderCancelled",
                                        "orderId": order_id,
                                        "reason": reason,
                                        "timestamp": datetime.now(timezone.utc).isoformat(),
                                    },
                                )
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Order Saga consumer error (retrying in 3s): %s", exc)
            await asyncio.sleep(3)
        finally:
            if connection and not connection.is_closed:
                await connection.close()
                connection = None


# ==============================================================================
# Pydantic Models & RBAC
# ==============================================================================
class OrderItemInput(BaseModel):
    productId: str
    quantity: int = Field(..., ge=1)


class CreateOrderRequest(BaseModel):
    userId: Optional[str] = None
    items: list[OrderItemInput] = Field(..., min_length=1)
    totalAmount: float
    simulateFailure: bool = False


class CancelOrderRequest(BaseModel):
    reason: str = "Cancelled by user"


class PayOrderRequest(BaseModel):
    transactionId: Optional[str] = None


def verify_order_access(
    x_user_role: Optional[str] = Header(default=None, alias="X-User-Role"),
    x_internal_service: Optional[str] = Header(default=None, alias="X-Internal-Service"),
):
    if x_internal_service and x_internal_service == INTERNAL_SERVICE_TOKEN:
        return "internal"
    if not x_user_role:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-User-Role header from Gateway",
        )
    if x_user_role not in {"user", "admin"}:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden: invalid role",
        )
    return x_user_role


read_consumer_task: Optional[asyncio.Task] = None
saga_consumer_task: Optional[asyncio.Task] = None
stop_event = asyncio.Event()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global kafka_producer, rmq_connection, rmq_channel, rmq_exchange
    global read_consumer_task, saga_consumer_task

    for attempt in range(1, 15):
        try:
            kafka_producer = AIOKafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            await kafka_producer.start()
            logger.info("Kafka producer connected to %s", KAFKA_BOOTSTRAP_SERVERS)
            break
        except Exception as exc:
            logger.warning("Kafka producer init attempt %d failed: %s", attempt, exc)
            kafka_producer = None
            await asyncio.sleep(2)

    try:
        rmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
        rmq_channel = await rmq_connection.channel()
        rmq_exchange = await rmq_channel.declare_exchange(
            SAGA_EXCHANGE,
            aio_pika.ExchangeType.TOPIC,
            durable=True,
        )
    except Exception as exc:
        logger.warning("RabbitMQ init deferred: %s", exc)

    read_consumer_task = asyncio.create_task(run_kafka_read_consumer(stop_event))
    saga_consumer_task = asyncio.create_task(run_saga_consumer(stop_event))

    await register_service(
        service_name=SERVICE_NAME,
        service_id=SERVICE_ID,
        address=SERVICE_HOST,
        port=PORT,
    )

    yield

    stop_event.set()
    for task in (read_consumer_task, saga_consumer_task):
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
    if kafka_producer:
        await kafka_producer.stop()
    if rmq_connection and not rmq_connection.is_closed:
        await rmq_connection.close()
    await deregister_service(SERVICE_ID)


app = FastAPI(
    title="Order Service",
    description="Сервис заказов: CQRS + Event Sourcing (Kafka), Saga (RabbitMQ), gRPC + Circuit Breaker",
    version="1.0.0",
    lifespan=lifespan,
)

router = APIRouter()


@router.post("/orders", status_code=status.HTTP_201_CREATED)
async def create_order(
    body: CreateOrderRequest,
    x_user_id: Optional[str] = Header(default=None, alias="X-User-Id"),
    _role: str = Depends(verify_order_access),
):
    order_id = str(uuid.uuid4())
    user_id = body.userId or x_user_id or "user-1"
    created_at = datetime.now(timezone.utc).isoformat()
    items_list = [item.model_dump() for item in body.items]

    payload = {
        "orderId": order_id,
        "userId": user_id,
        "items": items_list,
        "totalAmount": body.totalAmount,
        "createdAt": created_at,
        "simulateFailure": body.simulateFailure,
    }

    async with event_store_lock:
        event = await append_and_publish_event(order_id, "OrderCreated", payload)

    # Асинхронная публикация в RabbitMQ для Saga-хореографии (без прямого вызова Payment по HTTP/gRPC)
    await publish_saga_event("OrderCreated", payload)

    return {
        "orderId": order_id,
        "userId": user_id,
        "status": "PENDING",
        "totalAmount": body.totalAmount,
        "createdAt": created_at,
        "eventId": event["eventId"],
        "version": event["version"],
    }


@router.post("/orders/{order_id}/pay")
async def pay_order(
    order_id: str,
    body: Optional[PayOrderRequest] = None,
    _role: str = Depends(verify_order_access),
):
    async with event_store_lock:
        events = get_order_events(order_id)
        current = rehydrate_order(events)
        if not current:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")

        if current["status"] in {"PAID", "CONFIRMED"}:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Order cannot be paid in status {current['status']}",
            )
        if current["status"] == "CANCELLED":
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Cannot pay a cancelled order",
            )

        tx_id = (body.transactionId if body and body.transactionId else None) or f"tx-{uuid.uuid4().hex[:12]}"
        event = await append_and_publish_event(
            order_id,
            "OrderPaid",
            {"transactionId": tx_id, "amount": current["totalAmount"]},
        )
        rehydrated = rehydrate_order(get_order_events(order_id))

    return {
        "orderId": order_id,
        "status": rehydrated["status"],
        "transactionId": tx_id,
        "version": event["version"],
    }


@router.post("/orders/{order_id}/cancel")
async def cancel_order(
    order_id: str,
    body: Optional[CancelOrderRequest] = None,
    _role: str = Depends(verify_order_access),
):
    reason = body.reason if body else "Cancelled by user"
    async with event_store_lock:
        events = get_order_events(order_id)
        current = rehydrate_order(events)
        if not current:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")

        if current["status"] == "CANCELLED":
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Order is already cancelled",
            )

        event = await append_and_publish_event(
            order_id,
            "OrderCancelled",
            {"reason": reason},
        )
        rehydrated = rehydrate_order(get_order_events(order_id))

    await publish_saga_event(
        "OrderCancelled",
        {
            "eventType": "OrderCancelled",
            "orderId": order_id,
            "reason": reason,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
    )

    return {
        "orderId": order_id,
        "status": rehydrated["status"],
        "reason": reason,
        "version": event["version"],
    }


@router.get("/orders/expanded")
async def get_expanded_orders(
    userId: Optional[str] = Query(default=None),
    _role: str = Depends(verify_order_access),
):
    orders = list(read_orders.values())
    if userId:
        orders = [o for o in orders if o["userId"] == userId]

    product_ids = {
        item["productId"]
        for order in orders
        for item in order.get("items", [])
    }
    products_map: dict[str, dict] = {}
    if product_ids:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get(
                f"{CATALOG_LB_URL}/products",
                params={"ids": ",".join(sorted(product_ids))},
                headers={"X-Internal-Service": INTERNAL_SERVICE_TOKEN},
            )
            if resp.status_code == 200:
                for p in resp.json().get("items", []):
                    products_map[p["id"]] = p

    expanded = []
    for order in orders:
        expanded.append(
            {
                **order,
                "items": [
                    {
                        "quantity": item["quantity"],
                        "product": products_map.get(
                            item["productId"],
                            {"id": item["productId"], "name": "Unknown", "price": 0.0},
                        ),
                    }
                    for item in order.get("items", [])
                ],
            }
        )
    return {"items": expanded}


@router.get("/orders")
def list_orders(
    userId: Optional[str] = Query(default=None),
    _role: str = Depends(verify_order_access),
):
    # Чтение ТОЛЬКО из Read-модели (CQRS)
    orders = list(read_orders.values())
    if userId:
        orders = [o for o in orders if o["userId"] == userId]
    return {"items": orders, "source": "read-model"}


@router.get("/orders/{order_id}")
def get_order_by_id(order_id: str, _role: str = Depends(verify_order_access)):
    # Чтение ТОЛЬКО из Read-модели (CQRS)
    order = read_orders.get(order_id)
    if not order:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Order not found in read-model",
        )
    return order


@router.get("/orders/{order_id}/events")
def inspect_order_events(order_id: str, _role: str = Depends(verify_order_access)):
    events = get_order_events(order_id)
    if not events:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="No events for order")
    rehydrated = rehydrate_order(events)
    return {
        "orderId": order_id,
        "eventCount": len(events),
        "events": events,
        "rehydratedState": rehydrated,
    }


@router.api_route("/check-payment/{order_id}", methods=["GET", "POST"])
async def check_payment_with_cb(
    order_id: str,
    amount: float = Query(default=100.0),
    simulate_failure: bool = Query(default=False),
    _role: str = Depends(verify_order_access),
):
    try:
        result = await asyncio.to_thread(
            payment_breaker.call,
            _invoke_grpc_check_payment,
            order_id,
            amount,
            simulate_failure,
        )
        return {
            "order_id": order_id,
            **result,
            "circuit_state": payment_breaker.current_state,
            "fallback": False,
        }
    except pybreaker.CircuitBreakerError:
        logger.warning(
            "Circuit Breaker OPEN — returning fallback response for order_id=%s",
            order_id,
        )
        return JSONResponse(status_code=200, content=payment_fallback(order_id))
    except grpc.RpcError as exc:
        logger.error("gRPC error while CB state=%s: %s", payment_breaker.current_state, exc.details())
        if payment_breaker.current_state == "open":
            return JSONResponse(status_code=200, content=payment_fallback(order_id))
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "order_id": order_id,
                "status": "FAILED",
                "message": exc.details() or "Payment gRPC call failed",
                "circuit_state": payment_breaker.current_state,
                "fail_counter": payment_breaker.fail_counter,
            },
        )


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": SERVICE_NAME,
        "circuit_state": payment_breaker.current_state,
    }


app.include_router(router)
app.include_router(router, prefix="/api")
