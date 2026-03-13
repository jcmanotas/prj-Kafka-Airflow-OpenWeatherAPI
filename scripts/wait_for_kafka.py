"""
scripts/wait_for_kafka.py
=========================
Script de utilidad: espera a que Kafka esté listo antes de lanzar el producer/consumer.

¿Por qué existe?
En Docker Compose, "depends_on: kafka: condition: service_healthy" espera
a que el healthcheck de Kafka pase. Pero a veces Kafka reporta healthy
antes de estar listo para aceptar conexiones de clientes.

Este script hace un "deep health check": intenta listar topics reales,
lo cual confirma que Kafka está 100% operacional.

Uso típico en Dockerfile CMD:
  python /app/scripts/wait_for_kafka.py && python producer.py

O en docker-compose como entrypoint:
  entrypoint: ["sh", "-c", "python /scripts/wait_for_kafka.py && python producer.py"]
"""

import os
import sys
import time

from confluent_kafka.admin import AdminClient
from confluent_kafka import KafkaException

BOOTSTRAP_SERVERS  = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
MAX_RETRIES        = 30
RETRY_INTERVAL_SEC = 5


def wait_for_kafka():
    print(f"⏳ Waiting for Kafka at {BOOTSTRAP_SERVERS}...")

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            # list_topics con timeout corto: si falla, Kafka no está listo
            metadata = admin.list_topics(timeout=5)
            topic_count = len(metadata.topics)
            print(f"✅ Kafka is ready! Found {topic_count} topic(s). (attempt {attempt})")
            return True

        except KafkaException as e:
            print(f"   Attempt {attempt}/{MAX_RETRIES}: Kafka not ready yet — {e}")

        except Exception as e:
            print(f"   Attempt {attempt}/{MAX_RETRIES}: Unexpected error — {e}")

        time.sleep(RETRY_INTERVAL_SEC)

    print(f"❌ Kafka did not become ready after {MAX_RETRIES} attempts.")
    sys.exit(1)


if __name__ == "__main__":
    wait_for_kafka()
