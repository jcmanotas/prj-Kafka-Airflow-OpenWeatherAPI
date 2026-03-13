FROM python:3.11-slim

LABEL maintainer="data-platform-workshop"
LABEL description="Weather Kafka Consumer → SQLite"

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements/consumer.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer/consumer.py      consumer.py
COPY scripts/wait_for_kafka.py scripts/wait_for_kafka.py
COPY scripts/check_pipeline.py scripts/check_pipeline.py
COPY database/init.sql         database/init.sql

RUN mkdir -p /data

RUN useradd -m -u 1000 appuser && \
    chown -R appuser:appuser /app && \
    chown -R appuser:appuser /data
USER appuser

CMD ["sh", "-c", "python scripts/wait_for_kafka.py && python -u consumer.py"]
