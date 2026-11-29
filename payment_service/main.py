import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import logging
import os
import random
from typing import Optional
import uuid

import aio_pika
from fastapi import FastAPI
import grpc

import payment_pb2
import payment_pb2_grpc
from common.consul import deregister_service, register_service

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [payment-service] %(message)s",
)
logger = logging.getLogger("payment-service")

PORT = int(os.environ.get("PORT", "8005"))
GRPC_PORT = int(os.environ.get("GRPC_PORT", "50051"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "payment-service")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "payment")
SERVICE_ID = f"{SERVICE_NAME}-{SERVICE_HOST}-{PORT}"

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
RANDOM_FAILURE_RATE = float(os.environ.get("RANDOM_FAILURE_RATE", "0.0"))
EXCHANGE_NAME = "saga_events"


class PaymentGrpcServicer(payment_pb2_grpc.PaymentServiceServicer):
    async def CheckPaymentStatus(
        self,
        request: payment_pb2.PaymentRequest,
        context: grpc.aio.ServicerContext,
    ) -> payment_pb2.PaymentResponse:
        logger.info(
            "gRPC CheckPaymentStatus called: order_id=%s amount=%.2f simulate_failure=%s",
            request.order_id,
            request.amount,
            request.simulate_failure,
        )

        if request.simulate_failure:
            logger.warning("gRPC CheckPaymentStatus simulated failure -> UNAVAILABLE")
            await context.abort(
                grpc.StatusCode.UNAVAILABLE,
                "Payment gateway simulated failure (UNAVAILABLE)",
            )

        if RANDOM_FAILURE_RATE > 0 and random.random() < RANDOM_FAILURE_RATE:
            logger.warning("gRPC CheckPaymentStatus random failure -> UNAVAILABLE")
            await context.abort(
                grpc.StatusCode.UNAVAILABLE,
                "Random transient payment failure",
            )

        tx_id = f"tx-{uuid.uuid4().hex[:12]}"
        return payment_pb2.PaymentResponse(
            transaction_id=tx_id,
            status="SUCCESS",
            message=f"Payment for order {request.order_id} verified",
        )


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
            queue = await channel.declare_queue("payment.order_created", durable=True)
            await queue.bind(exchange, routing_key="OrderCreated")

            logger.info("RabbitMQ consumer subscribed to OrderCreated")

            async with queue.iterator() as queue_iter:
                async for message in queue_iter:
                    if stop_event.is_set():
                        break
                    async with message.process():
                        data = json.loads(message.body.decode("utf-8"))
                        order_id = data.get("orderId")
                        total_amount = float(data.get("totalAmount", 0))
                        simulate_failure = bool(data.get("simulateFailure", False))

                        logger.info(
                            "Received OrderCreated: orderId=%s totalAmount=%.2f simulateFailure=%s",
                            order_id,
                            total_amount,
                            simulate_failure,
                        )

                        should_fail = (
                            total_amount < 0
                            or simulate_failure
                            or (RANDOM_FAILURE_RATE > 0 and random.random() < RANDOM_FAILURE_RATE)
                        )

                        if should_fail:
                            reason = (
                                "Negative order amount"
                                if total_amount < 0
                                else "Simulated payment failure"
                            )
                            event_payload = {
                                "eventType": "PaymentFailed",
                                "orderId": order_id,
                                "reason": reason,
                                "timestamp": datetime.now(timezone.utc).isoformat(),
                            }
                            routing_key = "PaymentFailed"
                        else:
                            tx_id = f"tx-{uuid.uuid4().hex[:12]}"
                            event_payload = {
                                "eventType": "PaymentCompleted",
                                "orderId": order_id,
                                "transactionId": tx_id,
                                "amount": total_amount,
                                "timestamp": datetime.now(timezone.utc).isoformat(),
                            }
                            routing_key = "PaymentCompleted"

                        await exchange.publish(
                            aio_pika.Message(
                                body=json.dumps(event_payload).encode("utf-8"),
                                content_type="application/json",
                                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                            ),
                            routing_key=routing_key,
                        )
                        logger.info(
                            "Published %s for orderId=%s",
                            routing_key,
                            order_id,
                        )
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("RabbitMQ consumer error (retrying in 3s): %s", exc)
            await asyncio.sleep(3)
        finally:
            if connection and not connection.is_closed:
                await connection.close()
                connection = None


grpc_server: Optional[grpc.aio.Server] = None
consumer_task: Optional[asyncio.Task] = None
stop_event = asyncio.Event()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global grpc_server, consumer_task

    grpc_server = grpc.aio.server()
    payment_pb2_grpc.add_PaymentServiceServicer_to_server(
        PaymentGrpcServicer(),
        grpc_server,
    )
    grpc_server.add_insecure_port(f"[::]:{GRPC_PORT}")
    await grpc_server.start()
    logger.info("gRPC PaymentService listening on port %d", GRPC_PORT)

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
    if grpc_server:
        await grpc_server.stop(grace=2)
    await deregister_service(SERVICE_ID)


app = FastAPI(
    title="Payment Service",
    description="Микросервис оплаты (RabbitMQ Saga + gRPC PaymentService)",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": SERVICE_NAME,
        "grpc_port": GRPC_PORT,
    }
