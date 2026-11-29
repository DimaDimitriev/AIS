FROM python:3.11-slim

WORKDIR /app

COPY catalog_service/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY catalog_service ./catalog_service

ENV PYTHONPATH=/app
CMD ["sh", "-c", "uvicorn catalog_service.main:app --host 0.0.0.0 --port ${PORT:-8002}"]
