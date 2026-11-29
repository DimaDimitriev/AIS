FROM python:3.11-slim

WORKDIR /app

COPY graphql_gateway/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY graphql_gateway ./graphql_gateway

ENV PYTHONPATH=/app
CMD ["sh", "-c", "uvicorn graphql_gateway.main:app --host 0.0.0.0 --port ${PORT:-8008}"]
