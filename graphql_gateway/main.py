from contextlib import asynccontextmanager
import logging
import os
from typing import List

from fastapi import FastAPI
import httpx
import strawberry
from strawberry.config import StrawberryConfig
from strawberry.dataloader import DataLoader
from strawberry.fastapi import GraphQLRouter

from common.config import get_runtime_secret
from common.consul import deregister_service, register_service

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [graphql-gateway] %(message)s",
)
logger = logging.getLogger("graphql-gateway")

PORT = int(os.environ.get("PORT", "8008"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "graphql-gateway")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "graphql-gateway")
SERVICE_ID = f"{SERVICE_NAME}-{SERVICE_HOST}-{PORT}"

ORDER_SERVICE_URL = os.environ.get("ORDER_SERVICE_URL", "http://order:8004")
CATALOG_LB_URL = os.environ.get("CATALOG_LB_URL", "http://nginx:8081")
INTERNAL_SERVICE_TOKEN = get_runtime_secret("INTERNAL_SERVICE_TOKEN", fallback_random=False)


@strawberry.type(description="Товар из каталога (Catalog Service)")
class Product:
    id: strawberry.ID = strawberry.field(description="Уникальный идентификатор товара")
    name: str = strawberry.field(description="Название товара")
    price: float = strawberry.field(description="Цена товара")


@strawberry.type(description="Позиция заказа с агрегированными данными товара")
class OrderItem:
    product_id: strawberry.Private[str]
    quantity: int = strawberry.field(description="Количество единиц товара в заказе")

    @strawberry.field(description="Полная информация о товаре, подгружаемая через DataLoader")
    async def product(self, info: strawberry.Info) -> Product:
        loader: DataLoader = info.context["product_loader"]
        data = await loader.load(self.product_id)
        return Product(
            id=strawberry.ID(data["id"]),
            name=data["name"],
            price=float(data["price"]),
        )


@strawberry.type(description="Заказ пользователя из Order Service")
class Order:
    id: strawberry.ID = strawberry.field(description="Уникальный идентификатор заказа")
    userId: strawberry.ID = strawberry.field(description="Идентификатор пользователя")
    createdAt: str = strawberry.field(description="Дата и время создания заказа (ISO-8601)")
    status: str = strawberry.field(description="Текущий статус заказа (PENDING, PAID, CONFIRMED, CANCELLED)")
    totalAmount: float = strawberry.field(description="Общая сумма заказа")
    items: List[OrderItem] = strawberry.field(description="Список позиций заказа")


async def batch_load_products(keys: List[str]) -> List[dict]:
    unique_ids = list(dict.fromkeys(keys))
    products_map: dict[str, dict] = {}

    if unique_ids:
        logger.info("DataLoader batch fetching products from Catalog REST API: ids=%s", unique_ids)
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get(
                f"{CATALOG_LB_URL}/products",
                params={"ids": ",".join(unique_ids)},
                headers={"X-Internal-Service": INTERNAL_SERVICE_TOKEN},
            )
            if resp.status_code == 200:
                for p in resp.json().get("items", []):
                    products_map[p["id"]] = p

    return [
        products_map.get(
            key,
            {"id": key, "name": f"Unknown product ({key})", "price": 0.0},
        )
        for key in keys
    ]


@strawberry.type(description="Корневые запросы GraphQL Gateway (агрегация Order + Catalog)")
class Query:
    @strawberry.field(
        description="Получить все заказы пользователя с деталями товаров через DataLoader (решение проблемы N+1)"
    )
    async def ordersByUserId(self, userId: strawberry.ID) -> List[Order]:
        logger.info("GraphQL ordersByUserId called for userId=%s", userId)
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get(
                f"{ORDER_SERVICE_URL}/orders",
                params={"userId": str(userId)},
                headers={"X-Internal-Service": INTERNAL_SERVICE_TOKEN},
            )
            resp.raise_for_status()
            orders_data = resp.json().get("items", [])

        result: List[Order] = []
        for o in orders_data:
            order_items = [
                OrderItem(
                    product_id=item["productId"],
                    quantity=int(item["quantity"]),
                )
                for item in o.get("items", [])
            ]
            result.append(
                Order(
                    id=strawberry.ID(o["id"]),
                    userId=strawberry.ID(o["userId"]),
                    createdAt=str(o.get("createdAt", "")),
                    status=str(o.get("status", "PENDING")),
                    totalAmount=float(o.get("totalAmount", 0.0)),
                    items=order_items,
                )
            )
        return result


schema = strawberry.Schema(
    query=Query,
    config=StrawberryConfig(auto_camel_case=False),
)


async def get_context():
    return {
        "product_loader": DataLoader(load_fn=batch_load_products),
    }


graphql_app = GraphQLRouter(
    schema,
    graphql_ide="graphiql",
    context_getter=get_context,
)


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
    title="GraphQL Gateway",
    description="GraphQL шлюз (Strawberry GraphQL + DataLoader + Introspection)",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(graphql_app, prefix="/graphql")


@app.get("/health")
def health():
    return {"status": "ok", "service": SERVICE_NAME}
