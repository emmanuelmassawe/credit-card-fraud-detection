FROM python:3.10-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt locust>=2.30.0

COPY fraud_scoring ./fraud_scoring
COPY services ./services
COPY loadgen ./loadgen

RUN useradd --create-home --shell /bin/bash appuser && \
    chown -R appuser:appuser /app

USER appuser

CMD ["locust", "-f", "loadgen/locustfile.py", "--headless", "-u", "10", "-r", "5", "-t", "30s", "--host", "http://api:8000"]
