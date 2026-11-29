FROM python:3.11-slim

WORKDIR /app

COPY analytics_service/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY analytics_service ./analytics_service

ENV PYTHONPATH=/app
CMD ["sh", "-c", "uvicorn analytics_service.main:app --host 0.0.0.0 --port ${PORT:-8007}"]
