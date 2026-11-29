from contextlib import asynccontextmanager
import logging
import os
import secrets
from typing import Literal, Optional

from fastapi import Depends, FastAPI, Query, Request, Response, status
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import httpx
import jwt
from pydantic import BaseModel, Field

from api_gateway.rate_limit import build_rate_limiter_from_env
from common.config import get_runtime_secret
from common.consul import deregister_service, register_service

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [api-gateway] %(message)s",
)
logger = logging.getLogger("api-gateway")

PORT = int(os.environ.get("PORT", "8000"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "api-gateway")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "api-gateway")
SERVICE_ID = f"{SERVICE_NAME}-{SERVICE_HOST}-{PORT}"

JWT_SECRET = get_runtime_secret("JWT_SECRET")
JWT_ALGORITHM = os.environ.get("JWT_ALGORITHM", "HS256")

AUTH_SERVICE_URL = os.environ.get("AUTH_SERVICE_URL", "http://auth:8001")
CATALOG_LB_URL = os.environ.get("CATALOG_LB_URL", "http://nginx:8081")
ORDER_SERVICE_URL = os.environ.get("ORDER_SERVICE_URL", "http://order:8004")
ANALYTICS_SERVICE_URL = os.environ.get("ANALYTICS_SERVICE_URL", "http://analytics:8007")
GRAPHQL_GATEWAY_URL = os.environ.get("GRAPHQL_GATEWAY_URL", "http://graphql-gateway:8008")

rate_limiter = build_rate_limiter_from_env()
bearer_scheme = HTTPBearer(auto_error=False)

PUBLIC_PATHS = {
    "/",
    "/health",
    "/docs",
    "/api-docs",
    "/redoc",
    "/openapi.json",
    "/auth/register",
    "/auth/login",
    "/api/auth/register",
    "/api/auth/login",
    "/graphql",
    "/graphql/",
}

LOGIN_PATHS = {"/auth/login", "/api/auth/login"}
RATE_LIMIT_EXEMPT_PATHS = {"/health"}


def _extract_client_ip(request: Request) -> str:
    xff = request.headers.get("X-Forwarded-For")
    if xff:
        return xff.split(",")[0].strip()
    x_real_ip = request.headers.get("X-Real-IP")
    if x_real_ip:
        return x_real_ip.strip()
    return request.client.host if request.client else "unknown"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await register_service(
        service_name=SERVICE_NAME,
        service_id=SERVICE_ID,
        address=SERVICE_HOST,
        port=PORT,
    )
    yield
    await deregister_service(SERVICE_ID)


app = FastAPI(
    title="Unified Microservices API Gateway (Labs 2-7)",
    description=(
        "Единый API Gateway: JWT-валидация, Rate Limiting (X-RateLimit-*), "
        "маршрутизация к Auth, Catalog (Nginx Load Balancer), Order (CQRS/Saga/gRPC CB), "
        "Analytics и GraphQL Gateway."
    ),
    version="1.0.0",
    openapi_version="3.1.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)


@app.middleware("http")
async def security_and_rate_limit_middleware(request: Request, call_next):
    path = request.url.path

    # 1. Rate Limiting (Lab 7)
    rate_headers: dict[str, str] = {}
    if path not in RATE_LIMIT_EXEMPT_PATHS:
        client_ip = _extract_client_ip(request)
        bucket = "login" if (path in LOGIN_PATHS and request.method == "POST") else "global"
        allowed, rate_headers = rate_limiter.check(client_ip, bucket)
        if not allowed:
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={"error": "Too Many Requests: rate limit exceeded"},
                headers=rate_headers,
            )

    # 2. JWT Authentication (Lab 7)
    if path not in PUBLIC_PATHS and not path.startswith("/docs"):
        auth_header = request.headers.get("Authorization", "")
        if not auth_header.startswith("Bearer "):
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"error": "No token"},
                headers=rate_headers,
            )

        token = auth_header.split(" ", 1)[1].strip()
        try:
            decoded = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
            request.state.user_id = str(decoded.get("sub", ""))
            request.state.user_role = str(decoded.get("role", "user"))
        except jwt.ExpiredSignatureError:
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"error": "Token expired"},
                headers=rate_headers,
            )
        except jwt.InvalidTokenError:
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"error": "Invalid token"},
                headers=rate_headers,
            )
    else:
        request.state.user_id = None
        request.state.user_role = None

    response: Response = await call_next(request)
    for k, v in rate_headers.items():
        response.headers[k] = v
    return response


async def _proxy_request(request: Request, target_base: str, target_path: str) -> Response:
    url = f"{target_base}{target_path}"
    if request.url.query:
        url = f"{url}?{request.url.query}"

    # Удаляем недоверенные заголовки идентификации от клиента и подставляем проверенные из JWT
    headers = {
        k: v
        for k, v in request.headers.items()
        if k.lower()
        not in {"host", "content-length", "x-user-id", "x-user-role", "x-internal-service"}
    }
    if getattr(request.state, "user_id", None):
        headers["X-User-Id"] = request.state.user_id
    if getattr(request.state, "user_role", None):
        headers["X-User-Role"] = request.state.user_role

    body = await request.body()

    async with httpx.AsyncClient(timeout=15.0) as client:
        upstream_resp = await client.request(
            method=request.method,
            url=url,
            headers=headers,
            content=body,
        )

    excluded = {"content-encoding", "transfer-encoding", "connection"}
    resp_headers = {
        k: v for k, v in upstream_resp.headers.items() if k.lower() not in excluded
    }
    return Response(
        content=upstream_resp.content,
        status_code=upstream_resp.status_code,
        headers=resp_headers,
        media_type=upstream_resp.headers.get("content-type"),
    )


# ==============================================================================
# OpenAPI 3.1 Schemas & Swagger UI (/api-docs и /docs) — Lab 3
# ==============================================================================
class RegisterSchema(BaseModel):
    email: Optional[str] = Field(default=None, examples=["user@example.com"])
    username: Optional[str] = Field(default=None, examples=["alice"])
    password: str = Field(..., examples=["secret123"])
    role: Literal["user", "admin"] = "user"


class LoginSchema(BaseModel):
    email: Optional[str] = Field(default=None, examples=["user@example.com"])
    username: Optional[str] = Field(default=None, examples=["alice"])
    password: str = Field(..., examples=["secret123"])


class ProductCreateSchema(BaseModel):
    id: Optional[str] = None
    name: str = Field(..., examples=["Gaming Monitor"])
    price: float = Field(..., gt=0, examples=[499.99])
    description: str = ""
    stock: int = 10


class OrderItemSchema(BaseModel):
    productId: str = Field(..., examples=["prod-1"])
    quantity: int = Field(..., ge=1, examples=[2])


class OrderCreateSchema(BaseModel):
    userId: Optional[str] = Field(default=None, examples=["user-1"])
    items: list[OrderItemSchema]
    totalAmount: float = Field(..., examples=[1500.0])
    simulateFailure: bool = False


@app.get("/api-docs", include_in_schema=False)
async def custom_swagger_ui():
    return get_swagger_ui_html(
        openapi_url=app.openapi_url,
        title=f"{app.title} - Swagger UI",
    )


@app.get("/health", tags=["System"])
def health():
    return {"status": "ok", "service": SERVICE_NAME}


# --- Auth Routes ---
@app.post("/auth/register", tags=["Auth"], summary="Регистрация пользователя (bcrypt)")
@app.post("/api/auth/register", tags=["Auth"], include_in_schema=False)
async def auth_register(body: RegisterSchema, request: Request):
    return await _proxy_request(request, AUTH_SERVICE_URL, "/register")


@app.post("/auth/login", tags=["Auth"], summary="Вход и получение JWT-токена (лимит 5/15мин)")
@app.post("/api/auth/login", tags=["Auth"], include_in_schema=False)
async def auth_login(body: LoginSchema, request: Request):
    return await _proxy_request(request, AUTH_SERVICE_URL, "/login")


@app.get(
    "/auth/me",
    tags=["Auth"],
    summary="Профиль текущего пользователя (защищён JWT)",
    dependencies=[Depends(bearer_scheme)],
)
@app.get("/me", tags=["Auth"], include_in_schema=False)
@app.get("/api/auth/me", tags=["Auth"], include_in_schema=False)
async def auth_me(request: Request):
    return await _proxy_request(request, AUTH_SERVICE_URL, "/me")


# --- Catalog Routes (через Nginx Upstream Load Balancer) ---
@app.get(
    "/catalog/products",
    tags=["Catalog"],
    summary="Список товаров с пагинацией (балансировка Nginx + instance_id)",
    dependencies=[Depends(bearer_scheme)],
)
@app.get("/api/catalog/products", tags=["Catalog"], include_in_schema=False)
async def catalog_list(
    request: Request,
    ids: Optional[str] = Query(default=None, description="Список ID через запятую"),
    page: int = Query(default=1, ge=1),
    limit: int = Query(default=20, ge=1, le=100),
):
    return await _proxy_request(request, CATALOG_LB_URL, "/products")


@app.get(
    "/catalog/products/{product_id}",
    tags=["Catalog"],
    summary="Получение товара по ID",
    dependencies=[Depends(bearer_scheme)],
)
@app.get("/api/catalog/products/{product_id}", tags=["Catalog"], include_in_schema=False)
async def catalog_get(product_id: str, request: Request):
    return await _proxy_request(request, CATALOG_LB_URL, f"/products/{product_id}")


@app.post(
    "/catalog/products",
    tags=["Catalog"],
    summary="Создание товара (RBAC: только admin)",
    dependencies=[Depends(bearer_scheme)],
)
@app.post("/api/catalog/products", tags=["Catalog"], include_in_schema=False)
async def catalog_create(body: ProductCreateSchema, request: Request):
    return await _proxy_request(request, CATALOG_LB_URL, "/products")


@app.put(
    "/catalog/products/{product_id}",
    tags=["Catalog"],
    summary="Обновление товара (RBAC: только admin)",
    dependencies=[Depends(bearer_scheme)],
)
@app.put("/api/catalog/products/{product_id}", tags=["Catalog"], include_in_schema=False)
async def catalog_update(product_id: str, body: ProductCreateSchema, request: Request):
    return await _proxy_request(request, CATALOG_LB_URL, f"/products/{product_id}")


@app.delete(
    "/catalog/products/{product_id}",
    tags=["Catalog"],
    summary="Удаление товара (RBAC: только admin)",
    dependencies=[Depends(bearer_scheme)],
)
@app.delete("/api/catalog/products/{product_id}", tags=["Catalog"], include_in_schema=False)
async def catalog_delete(product_id: str, request: Request):
    return await _proxy_request(request, CATALOG_LB_URL, f"/products/{product_id}")


# --- Order Routes (CQRS + Event Sourcing + Saga) ---
@app.post(
    "/orders",
    tags=["Orders (CQRS + Saga)"],
    summary="Создать заказ (Event Store + Kafka + RabbitMQ Saga)",
    dependencies=[Depends(bearer_scheme)],
)
@app.post("/api/orders", tags=["Orders (CQRS + Saga)"], include_in_schema=False)
async def orders_create(body: OrderCreateSchema, request: Request):
    return await _proxy_request(request, ORDER_SERVICE_URL, "/orders")


@app.post(
    "/orders/{order_id}/pay",
    tags=["Orders (CQRS + Saga)"],
    summary="Оплатить заказ (Write Side: Rehydration + Event Store)",
    dependencies=[Depends(bearer_scheme)],
)
@app.post("/api/orders/{order_id}/pay", tags=["Orders (CQRS + Saga)"], include_in_schema=False)
async def orders_pay(order_id: str, request: Request):
    return await _proxy_request(request, ORDER_SERVICE_URL, f"/orders/{order_id}/pay")


@app.post(
    "/orders/{order_id}/cancel",
    tags=["Orders (CQRS + Saga)"],
    summary="Отменить заказ (Write Side + компенсация)",
    dependencies=[Depends(bearer_scheme)],
)
@app.post("/api/orders/{order_id}/cancel", tags=["Orders (CQRS + Saga)"], include_in_schema=False)
async def orders_cancel(order_id: str, request: Request):
    return await _proxy_request(request, ORDER_SERVICE_URL, f"/orders/{order_id}/cancel")


@app.get(
    "/orders",
    tags=["Orders (CQRS + Saga)"],
    summary="Список заказов (Read Side: только из Read-модели)",
    dependencies=[Depends(bearer_scheme)],
)
@app.get("/api/orders", tags=["Orders (CQRS + Saga)"], include_in_schema=False)
async def orders_list(request: Request, userId: Optional[str] = Query(default=None)):
    return await _proxy_request(request, ORDER_SERVICE_URL, "/orders")


@app.get(
    "/orders/expanded",
    tags=["Orders (CQRS + Saga)"],
    summary="Расширенные заказы с деталями товаров (для сравнения REST vs GraphQL)",
    dependencies=[Depends(bearer_scheme)],
)
@app.get("/api/orders/expanded", tags=["Orders (CQRS + Saga)"], include_in_schema=False)
async def orders_expanded(request: Request, userId: Optional[str] = Query(default=None)):
    return await _proxy_request(request, ORDER_SERVICE_URL, "/orders/expanded")


@app.get(
    "/orders/{order_id}",
    tags=["Orders (CQRS + Saga)"],
    summary="Получить заказ по ID (Read Side: только из Read-модели)",
    dependencies=[Depends(bearer_scheme)],
)
@app.get("/api/orders/{order_id}", tags=["Orders (CQRS + Saga)"], include_in_schema=False)
async def orders_get(order_id: str, request: Request):
    return await _proxy_request(request, ORDER_SERVICE_URL, f"/orders/{order_id}")


@app.get(
    "/orders/{order_id}/events",
    tags=["Orders (CQRS + Saga)"],
    summary="Поток событий заказа в Event Store (отладка Event Sourcing)",
    dependencies=[Depends(bearer_scheme)],
)
async def orders_events(order_id: str, request: Request):
    return await _proxy_request(request, ORDER_SERVICE_URL, f"/orders/{order_id}/events")


# --- Payment gRPC + Circuit Breaker (Lab 5) ---
@app.api_route(
    "/check-payment/{order_id}",
    methods=["GET", "POST"],
    tags=["Payment gRPC + Circuit Breaker"],
    summary="Проверка оплаты по gRPC через Circuit Breaker (поддерживает simulate_failure=true)",
    dependencies=[Depends(bearer_scheme)],
)
async def check_payment(
    order_id: str,
    request: Request,
    amount: float = Query(default=100.0),
    simulate_failure: bool = Query(default=False),
):
    return await _proxy_request(request, ORDER_SERVICE_URL, f"/check-payment/{order_id}")


# --- Analytics (Lab 6) ---
@app.get(
    "/analytics/summary",
    tags=["Analytics"],
    summary="Агрегированная статистика заказов из Kafka",
    dependencies=[Depends(bearer_scheme)],
)
async def analytics_summary(request: Request):
    return await _proxy_request(request, ANALYTICS_SERVICE_URL, "/analytics/summary")


# --- GraphQL Gateway (Lab 3) ---
@app.api_route("/graphql", methods=["GET", "POST"], tags=["GraphQL"])
@app.api_route("/graphql/", methods=["GET", "POST"], include_in_schema=False)
async def graphql_proxy(request: Request):
    return await _proxy_request(request, GRAPHQL_GATEWAY_URL, "/graphql")
