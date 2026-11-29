FROM python:3.11-slim

WORKDIR /app

COPY order_service/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY proto ./proto
RUN python -m grpc_tools.protoc -I./proto --python_out=. --grpc_python_out=. ./proto/payment.proto

COPY common ./common
COPY order_service ./order_service

ENV PYTHONPATH=/app
CMD ["sh", "-c", "uvicorn order_service.main:app --host 0.0.0.0 --port ${PORT:-8004}"]
