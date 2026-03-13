FROM python:3.11-slim

LABEL maintainer="data-platform-workshop"
LABEL description="Weather Kafka Producer — Open-Meteo (no API key required)"

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements/producer.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY producer/producer.py      producer.py
COPY scripts/wait_for_kafka.py scripts/wait_for_kafka.py

RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

CMD ["sh", "-c", "python scripts/wait_for_kafka.py && python -u producer.py"]
