# Единая микросервисная backend-система на Python (FastAPI) — ЛР №2–7

Единый контейнеризированный backend, реализующий требования лабораторных работ №2–7 на Python (FastAPI).

## Состав сервисов

- **nginx** (`:80` внешняя точка входа, `:8081` внутренний балансировщик для `catalog-1` и `catalog-2`) — ЛР №2
- **api-gateway** (`FastAPI`) — JWT-валидация, проброс `X-User-Id` / `X-User-Role`, Rate Limiting (`X-RateLimit-*`), OpenAPI 3.1 Swagger UI (`/api-docs`, `/docs`) — ЛР №2, №3, №7
- **auth** (`FastAPI`) — регистрация/логин с `passlib` (`bcrypt`) и `PyJWT`, эндпоинт `/me` — ЛР №2, №3, №7
- **catalog-1** и **catalog-2** (`FastAPI`, единый образ `unified-catalog-service`) — CRUD товаров, возврат `instance_id`, RBAC (`admin` на запись), батч-фильтр `?ids=` — ЛР №2, №3, №7
- **graphql-gateway** (`Strawberry GraphQL`) — схема `Product`, `OrderItem`, `Order`, `ordersByUserId`, `DataLoader` (решение N+1), Introspection и Playground (`/graphql`) — ЛР №3
- **order** (`FastAPI`) — Write Side (`Event Store` + `rehydration`), Read Side (проекция из Kafka `orders-events`), RabbitMQ Saga (компенсация при `PaymentFailed` и идемпотентность), gRPC-клиент `PaymentService` с `pybreaker` (Circuit Breaker + fallback) — ЛР №4, №5, №6, №7
- **payment** (`FastAPI` + `grpc.aio` `:50051` + `aio-pika`) — RabbitMQ Saga (`OrderCreated` -> `PaymentCompleted`/`PaymentFailed`, ошибка при `totalAmount < 0`) и gRPC-сервер по `proto/payment.proto` (флаг `simulate_failure`) — ЛР №4, №5
- **notification** (`FastAPI` + `aio-pika`) — подписка на `PaymentCompleted` и `OrderCancelled`, логирование отправки уведомлений и retry — ЛР №4
- **analytics** (`FastAPI` + `aiokafka`) — подписка на топик `orders-events`, агрегация метрик (`GET /analytics/summary`) — ЛР №6
- **consul** (`:8500`), **rabbitmq** (`:5672`, `:15672`), **kafka** + **kafka-ui** (`:8080`)

## Запуск (автоматическая конфигурация)

Секреты (`JWT_SECRET` и `INTERNAL_SERVICE_TOKEN`) автоматически генерируются при первом старте контейнером `secret-init` в общий Docker volume (при желании их можно переопределить через `.env` по шаблону `.env.example`).

1. Поднимите все контейнеры одной командой:
   ```bash
   docker compose up --build
   ```
2. Панели и документация:
   - Swagger UI (OpenAPI 3.1): `http://localhost/api-docs` (или `http://localhost/docs`)
   - GraphQL Playground (GraphiQL): `http://localhost/graphql`
   - Consul UI: `http://localhost:8500`
   - RabbitMQ Management UI: `http://localhost:15672` (`guest` / `guest`)
   - Kafka UI: `http://localhost:8080`

4. Автопроверка всех сценариев ЛР №2–7:
   ```bash
   python3 scripts/verify_labs.py
   ```
