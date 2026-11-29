FROM python:3.11-slim

WORKDIR /app

COPY api_gateway/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY api_gateway ./api_gateway

ENV PYTHONPATH=/app
CMD ["sh", "-c", "uvicorn api_gateway.main:app --host 0.0.0.0 --port ${PORT:-8000}"]
