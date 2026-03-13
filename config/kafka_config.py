"""
config/kafka_config.py
======================
Configuración centralizada de Kafka para todos los servicios.

Por qué existe este archivo:
- Evita duplicar la configuración de Kafka en producer y consumer
- Un solo lugar para cambiar parámetros como timeouts, retries, compresión
- Hace explícito qué parámetros son críticos y por qué
"""

import os
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC             = os.getenv("KAFKA_TOPIC", "weather_events")
CONSUMER_GROUP    = os.getenv("KAFKA_CONSUMER_GROUP", "weather_consumer_group")


# ── Producer config ───────────────────────────────────────────────────────────
PRODUCER_CONFIG = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,

    # acks="all" → espera confirmación de todos los brokers en sync
    # Más lento pero garantiza que el mensaje no se pierde
    "acks": "all",

    # Reintentos automáticos ante fallas transitorias de red
    "retries": 5,
    "retry.backoff.ms": 500,

    # linger.ms=10 → micro-batching: agrupa mensajes de los últimos 10ms
    # antes de enviar. Reduce llamadas de red sin impactar latencia notoriamente.
    "linger.ms": 10,

    # Compresión snappy: buen balance velocidad/ratio de compresión
    "compression.type": "snappy",

    # Idempotencia: garantiza que un mensaje no se duplica aunque se reintente
    "enable.idempotence": True,
}


# ── Consumer config ───────────────────────────────────────────────────────────
CONSUMER_CONFIG = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": CONSUMER_GROUP,

    # earliest → cuando el consumer arranca por primera vez,
    # lee desde el inicio del topic (no pierde mensajes históricos)
    "auto.offset.reset": "earliest",

    # enable.auto.commit=False → commit manual
    "enable.auto.commit": False,

    # Cuánto tiempo puede un consumer estar sin hacer poll() antes de ser
    # expulsado del grupo (rebalance)
    "max.poll.interval.ms": 300000,   # 5 minutos
    "session.timeout.ms": 45000,
    "heartbeat.interval.ms": 3000,
}


# ── Topic config (para creación programática) ─────────────────────────────────
TOPIC_CONFIG = {
    "name":               TOPIC,
    "num_partitions":     3,       # 3 particiones = hasta 3 consumers en paralelo
    "replication_factor": 1,       # 1 broker en dev, mínimo 3 en producción
    "config": {
        "retention.ms":    str(24 * 60 * 60 * 1000),   # 24 horas de retención
        "retention.bytes": str(1 * 1024 * 1024 * 1024), # 1 GB máximo por partición
        "cleanup.policy":  "delete",   # Borra mensajes viejos (vs "compact")
    }
}
