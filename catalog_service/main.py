from contextlib import asynccontextmanager
import logging
import os
from typing import Optional
import uuid

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, status
from pydantic import BaseModel, Field

from common.config import get_runtime_secret
from common.consul import deregister_service, register_service

INSTANCE_NAME = os.environ.get("INSTANCE_NAME", "catalog-1")
PORT = int(os.environ.get("PORT", "8002"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "catalog-service")
SERVICE_ID = f"{SERVICE_NAME}-{INSTANCE_NAME}"
INTERNAL_SERVICE_TOKEN = get_runtime_secret("INTERNAL_SERVICE_TOKEN", fallback_random=False)

logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [%(levelname)s] [{INSTANCE_NAME}] %(message)s",
)
logger = logging.getLogger("catalog-service")

# In-memory хранилище товаров (одинаковые начальные данные на обоих инстансах)
products_db: dict[str, dict] = {
    "prod-1": {
        "id": "prod-1",
        "name": "Mechanical Keyboard",
        "price": 500.0,
        "description": "Wireless mechanical keyboard with tactile switches",
        "stock": 25,
    },
    "prod-2": {
        "id": "prod-2",
        "name": "Ergonomic Mouse",
        "price": 500.0,
        "description": "Precision wireless optical mouse",
        "stock": 40,
    },
    "prod-3": {
        "id": "prod-3",
        "name": "4K USB-C Monitor",
        "price": 1200.0,
        "description": "27-inch IPS display with USB-C power delivery",
        "stock": 12,
    },
    "1": {
        "id": "1",
        "name": "Laptop Pro 14",
        "price": 1999.99,
        "description": "Developer workstation laptop",
        "stock": 10,
    },
    "5": {
        "id": "5",
        "name": "Noise-Cancelling Headphones",
        "price": 299.50,
        "description": "Over-ear studio ANC headphones",
        "stock": 18,
    },
    "9": {
        "id": "9",
        "name": "USB-C Docking Station",
        "price": 149.00,
        "description": "12-in-1 Thunderbolt/USB-C hub",
        "stock": 30,
    },
}


class ProductCreate(BaseModel):
    id: Optional[str] = None
    name: str = Field(..., min_length=1, max_length=120)
    price: float = Field(..., gt=0)
    description: str = ""
    stock: int = Field(default=10, ge=0)


class ProductUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=120)
    price: Optional[float] = Field(default=None, gt=0)
    description: Optional[str] = None
    stock: Optional[int] = Field(default=None, ge=0)


def verify_authenticated(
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


def verify_admin(
    x_user_role: Optional[str] = Header(default=None, alias="X-User-Role"),
):
    if not x_user_role:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-User-Role header from Gateway",
        )
    if x_user_role != "admin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden: admin only",
        )
    return x_user_role


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await register_service(
        service_name=SERVICE_NAME,
        service_id=SERVICE_ID,
        address=INSTANCE_NAME,
        port=PORT,
    )
    yield
    await deregister_service(SERVICE_ID)


app = FastAPI(
    title="Catalog Service",
    description="Микросервис каталога товаров (CRUD + instance_id + RBAC + Consul)",
    version="1.0.0",
    lifespan=lifespan,
)

router = APIRouter()


@router.get("/products")
def list_products(
    ids: Optional[str] = Query(default=None, description="Comma-separated product IDs"),
    page: int = Query(default=1, ge=1),
    limit: int = Query(default=20, ge=1, le=100),
    _role: str = Depends(verify_authenticated),
):
    if ids:
        requested_ids = [item.strip() for item in ids.split(",") if item.strip()]
        matched = [products_db[pid] for pid in requested_ids if pid in products_db]
        return {
            "instance_id": INSTANCE_NAME,
            "items": matched,
            "total": len(matched),
            "page": 1,
            "limit": len(matched),
        }

    all_items = list(products_db.values())
    start = (page - 1) * limit
    paged = all_items[start : start + limit]
    logger.info("GET /products handled by %s (count=%d)", INSTANCE_NAME, len(paged))
    return {
        "instance_id": INSTANCE_NAME,
        "items": paged,
        "total": len(all_items),
        "page": page,
        "limit": limit,
    }


@router.get("/products/{product_id}")
def get_product(product_id: str, _role: str = Depends(verify_authenticated)):
    product = products_db.get(product_id)
    if not product:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Product not found")
    return {
        "instance_id": INSTANCE_NAME,
        "product": product,
    }


@router.post("/products")
def create_product(body: ProductCreate, _admin: str = Depends(verify_admin)):
    pid = body.id or f"prod-{uuid.uuid4().hex[:8]}"
    if pid in products_db:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Product ID already exists")

    product = {
        "id": pid,
        "name": body.name,
        "price": body.price,
        "description": body.description,
        "stock": body.stock,
    }
    products_db[pid] = product
    logger.info("Created product %s on %s", pid, INSTANCE_NAME)
    return {
        "instance_id": INSTANCE_NAME,
        "product": product,
    }


@router.put("/products/{product_id}")
def update_product(
    product_id: str,
    body: ProductUpdate,
    _admin: str = Depends(verify_admin),
):
    product = products_db.get(product_id)
    if not product:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Product not found")

    if body.name is not None:
        product["name"] = body.name
    if body.price is not None:
        product["price"] = body.price
    if body.description is not None:
        product["description"] = body.description
    if body.stock is not None:
        product["stock"] = body.stock

    return {
        "instance_id": INSTANCE_NAME,
        "product": product,
    }


@router.delete("/products/{product_id}")
def delete_product(product_id: str, _admin: str = Depends(verify_admin)):
    product = products_db.pop(product_id, None)
    if not product:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Product not found")
    return {
        "instance_id": INSTANCE_NAME,
        "deleted": product_id,
    }


@app.get("/health")
def health():
    return {"status": "ok", "service": SERVICE_NAME, "instance_id": INSTANCE_NAME}


app.include_router(router)
app.include_router(router, prefix="/catalog")
app.include_router(router, prefix="/api/catalog")
