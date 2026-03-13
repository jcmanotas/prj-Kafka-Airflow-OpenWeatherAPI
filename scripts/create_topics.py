"""
scripts/create_topics.py
=========================
Crea los Kafka topics necesarios para el workshop.

¿Por qué no dejar que Kafka los cree automáticamente?
- KAFKA_AUTO_CREATE_TOPICS_ENABLE=true crea topics con configuración default
- Default: 1 partición, 1 réplica, retención indefinida
- Necesitamos: 3 particiones, retención 24h, compresión configurada
- Mejor práctica: crear topics explícitamente con la config correcta

Uso:
  python scripts/create_topics.py
  docker exec kafka python /scripts/create_topics.py
"""

import os
import sys

from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

TOPICS_TO_CREATE = [
    {
        "name": os.getenv("KAFKA_TOPIC", "weather_events"),
        "num_partitions": 3,
        "replication_factor": 1,
        "config": {
            "retention.ms":    str(24 * 60 * 60 * 1000),    # 24h
            "retention.bytes": str(512 * 1024 * 1024),       # 512MB
            "cleanup.policy":  "delete",
            "compression.type": "snappy",
        },
    },
]


def create_topics():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    # Ver cuáles topics ya existen
    existing = admin.list_topics(timeout=10).topics.keys()

    to_create = []
    for t in TOPICS_TO_CREATE:
        if t["name"] in existing:
            print(f"⚠️  Topic '{t['name']}' already exists — skipping")
        else:
            to_create.append(
                NewTopic(
                    topic=t["name"],
                    num_partitions=t["num_partitions"],
                    replication_factor=t["replication_factor"],
                    config=t["config"],
                )
            )

    if not to_create:
        print("✅ All topics already exist.")
        return

    futures = admin.create_topics(to_create)

    for topic_name, future in futures.items():
        try:
            future.result()
            print(f"✅ Topic '{topic_name}' created successfully")
        except KafkaException as e:
            if "TopicExistsException" in str(e):
                print(f"⚠️  Topic '{topic_name}' already exists (race condition)")
            else:
                print(f"❌ Failed to create topic '{topic_name}': {e}")
                sys.exit(1)


if __name__ == "__main__":
    create_topics()
