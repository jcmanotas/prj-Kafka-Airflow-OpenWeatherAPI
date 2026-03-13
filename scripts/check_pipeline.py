"""
check_pipeline.py
=================
Diagnóstico completo del pipeline. Corre dentro del consumer container:

    docker exec weather-consumer python scripts/check_pipeline.py
"""

import os
import sqlite3
from datetime import datetime, timezone, timedelta

from confluent_kafka.admin import AdminClient

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "weather_events")
SQLITE_PATH     = os.getenv("SQLITE_PATH", "/data/weather.sqlite")

PASS = "✅"
FAIL = "❌"
WARN = "⚠️ "

# ── Kafka ─────────────────────────────────────────────────────────────────────
def check_kafka():
    print("\n─── Kafka ────────────────────────────────────")
    try:
        admin    = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
        metadata = admin.list_topics(timeout=10)
        topics   = list(metadata.topics.keys())
        print(f"{PASS} Broker alcanzable: {KAFKA_BOOTSTRAP}")
        print(f"   Topics: {topics}")

        if KAFKA_TOPIC in topics:
            parts = metadata.topics[KAFKA_TOPIC].partitions
            print(f"{PASS} Topic '{KAFKA_TOPIC}' existe | {len(parts)} particiones")
        else:
            print(f"{WARN} Topic '{KAFKA_TOPIC}' no existe aún")

    except Exception as e:
        print(f"{FAIL} Kafka no alcanzable: {e}")


# ── SQLite ────────────────────────────────────────────────────────────────────
def check_sqlite():
    print("\n─── SQLite ───────────────────────────────────")
    if not os.path.exists(SQLITE_PATH):
        print(f"{FAIL} Archivo no encontrado: {SQLITE_PATH}")
        return

    try:
        conn = sqlite3.connect(SQLITE_PATH, timeout=5)
        print(f"{PASS} SQLite accesible: {SQLITE_PATH}")

        total = conn.execute("SELECT COUNT(*) FROM weather_events").fetchone()[0]
        print(f"   Total eventos: {total}")

        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        recent = conn.execute(
            "SELECT COUNT(*) FROM weather_events WHERE event_timestamp > ?", [cutoff]
        ).fetchone()[0]
        icon = PASS if recent > 0 else WARN
        print(f"{icon} Eventos últimos 10min: {recent}")

        latest = conn.execute("""
            SELECT city, temp_celsius, weather_main, event_timestamp
            FROM weather_events ORDER BY event_timestamp DESC LIMIT 1
        """).fetchone()
        if latest:
            print(f"   Último evento: {latest[0]} | {latest[1]}°C | {latest[2]} | {latest[3]}")

        conn.close()

    except Exception as e:
        print(f"{FAIL} SQLite error: {e}")


# ── Config ────────────────────────────────────────────────────────────────────
def check_config():
    print("\n─── Config ───────────────────────────────────")
    vars_ = [
        ("KAFKA_BOOTSTRAP_SERVERS", KAFKA_BOOTSTRAP),
        ("KAFKA_TOPIC",             KAFKA_TOPIC),
        ("SQLITE_PATH",             SQLITE_PATH),
    ]
    for name, val in vars_:
        icon = PASS if val else FAIL
        print(f"  {icon} {name}={val}")


# ── Main ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 50)
    print("  WEATHER PIPELINE DIAGNOSTIC")
    print(f"  {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC")
    print("=" * 50)
    check_config()
    check_kafka()
    check_sqlite()
    print("\n" + "=" * 50)