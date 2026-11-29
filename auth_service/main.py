from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import logging
import os
import secrets
from typing import Literal, Optional
import uuid

from fastapi import APIRouter, FastAPI, Header, HTTPException, status
import jwt
from passlib.context import CryptContext
from pydantic import BaseModel, Field, model_validator

from common.config import get_runtime_secret
from common.consul import deregister_service, register_service

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [auth-service] %(message)s",
)
logger = logging.getLogger("auth-service")

PORT = int(os.environ.get("PORT", "8001"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "auth-service")
SERVICE_HOST = os.environ.get("SERVICE_HOST", "auth")
SERVICE_ID = f"{SERVICE_NAME}-{SERVICE_HOST}-{PORT}"

JWT_SECRET = get_runtime_secret("JWT_SECRET")
JWT_ALGORITHM = os.environ.get("JWT_ALGORITHM", "HS256")
JWT_EXPIRE_MINUTES = int(os.environ.get("JWT_EXPIRE_MINUTES", "60"))

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

# In-memory хранилище пользователей
users_by_identifier: dict[str, dict] = {}
users_by_id: dict[str, dict] = {}


class RegisterRequest(BaseModel):
    username: Optional[str] = Field(default=None, min_length=2, max_length=64)
    email: Optional[str] = Field(default=None, min_length=3, max_length=128)
    password: str = Field(..., min_length=4, max_length=128)
    role: Literal["user", "admin"] = "user"

    @model_validator(mode="after")
    def validate_identifier(self) -> "RegisterRequest":
        if not self.username and not self.email:
            raise ValueError("Either 'username' or 'email' must be provided")
        return self


class LoginRequest(BaseModel):
    username: Optional[str] = None
    email: Optional[str] = None
    password: str

    @model_validator(mode="after")
    def validate_identifier(self) -> "LoginRequest":
        if not self.username and not self.email:
            raise ValueError("Either 'username' or 'email' must be provided")
        return self


class UserPublic(BaseModel):
    id: str
    username: str
    email: Optional[str] = None
    role: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: UserPublic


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
    title="Auth Service",
    description="Микросервис аутентификации и регистрации (JWT + bcrypt + Consul)",
    version="1.0.0",
    lifespan=lifespan,
)

router = APIRouter()


def _create_jwt(user: dict) -> str:
    now = datetime.now(timezone.utc)
    payload = {
        "sub": user["id"],
        "role": user["role"],
        "username": user["username"],
        "email": user.get("email"),
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=JWT_EXPIRE_MINUTES)).timestamp()),
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


@router.post("/register", response_model=UserPublic, status_code=status.HTTP_201_CREATED)
def register_user(body: RegisterRequest):
    identifier = (body.email or body.username or "").strip().lower()
    if identifier in users_by_identifier:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="User with this email or username already exists",
        )
    if body.username and body.username.strip().lower() in users_by_identifier:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Username already exists",
        )

    user_id = f"user-{uuid.uuid4().hex[:12]}"
    username = (body.username or body.email or "").strip()
    email = body.email.strip().lower() if body.email else None

    user_record = {
        "id": user_id,
        "username": username,
        "email": email,
        "role": body.role,
        "password_hash": pwd_context.hash(body.password),
    }

    users_by_id[user_id] = user_record
    users_by_identifier[identifier] = user_record
    if body.username:
        users_by_identifier[body.username.strip().lower()] = user_record
    if email:
        users_by_identifier[email] = user_record

    logger.info("Registered user id=%s role=%s", user_id, body.role)
    return UserPublic(
        id=user_record["id"],
        username=user_record["username"],
        email=user_record["email"],
        role=user_record["role"],
    )


@router.post("/login", response_model=TokenResponse)
def login_user(body: LoginRequest):
    identifier = (body.email or body.username or "").strip().lower()
    user_record = users_by_identifier.get(identifier)
    if not user_record or not pwd_context.verify(body.password, user_record["password_hash"]):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid credentials",
        )

    token = _create_jwt(user_record)
    logger.info("Issued JWT for user id=%s role=%s", user_record["id"], user_record["role"])
    return TokenResponse(
        access_token=token,
        user=UserPublic(
            id=user_record["id"],
            username=user_record["username"],
            email=user_record["email"],
            role=user_record["role"],
        ),
    )


@router.get("/me", response_model=UserPublic)
def get_current_user(
    authorization: Optional[str] = Header(default=None),
    x_user_id: Optional[str] = Header(default=None, alias="X-User-Id"),
    x_user_role: Optional[str] = Header(default=None, alias="X-User-Role"),
):
    if x_user_id and x_user_role:
        user_record = users_by_id.get(x_user_id)
        if user_record:
            return UserPublic(
                id=user_record["id"],
                username=user_record["username"],
                email=user_record["email"],
                role=user_record["role"],
            )
        return UserPublic(id=x_user_id, username=x_user_id, role=x_user_role)

    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid Authorization header",
        )

    token = authorization.split(" ", 1)[1].strip()
    try:
        decoded = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid token")

    user_id = decoded.get("sub")
    user_record = users_by_id.get(user_id)
    if user_record:
        return UserPublic(
            id=user_record["id"],
            username=user_record["username"],
            email=user_record["email"],
            role=user_record["role"],
        )

    return UserPublic(
        id=str(user_id),
        username=str(decoded.get("username") or user_id),
        email=decoded.get("email"),
        role=str(decoded.get("role", "user")),
    )


@app.get("/health")
def health():
    return {"status": "ok", "service": SERVICE_NAME}


app.include_router(router)
app.include_router(router, prefix="/auth")
app.include_router(router, prefix="/api/auth")
