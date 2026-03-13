"""
weather_pipeline.py
===================
Airflow DAG: Monitor del pipeline de clima en tiempo real.

Este DAG NO corre el pipeline directamente — el producer y consumer
son servicios Docker long-running. Airflow actúa como:

1. Health monitor   — verifica API, Kafka y SQLite
2. Data validator   — confirma que los datos están fluyendo
3. Alerter          — falla visiblemente cuando algo va mal

Control plane, no data plane.
Schedule: cada 5 minutos
"""

import os
from datetime import datetime, timedelta, timezone

import requests
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.exceptions import AirflowSkipException

# ── Default args ──────────────────────────────────────────────────────────────
default_args = {
    "owner":            "data-platform",
    "depends_on_past":  False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=1),
    "email_on_failure": False,
    "email_on_retry":   False,
}

# ── Config desde environment ──────────────────────────────────────────────────
KAFKA_BOOTSTRAP   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC       = os.getenv("KAFKA_TOPIC", "weather_events")
WEATHER_LATITUDE  = float(os.getenv("WEATHER_LATITUDE", "4.6097"))
WEATHER_LONGITUDE = float(os.getenv("WEATHER_LONGITUDE", "-74.0817"))
WEATHER_CITY      = os.getenv("WEATHER_CITY", "Bogota")
SQLITE_PATH       = os.getenv("SQLITE_PATH", "/data/weather.sqlite")


# ── DAG ───────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="weather_pipeline_monitor",
    default_args=default_args,
    description="Monitor del pipeline de clima en tiempo real",
    schedule="*/5 * * * *",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["data-platform", "weather", "monitoring"],
    doc_md="""
## Weather Pipeline Monitor

Monitorea la salud del pipeline de datos en tiempo real.

**Arquitectura:**
```
Open-Meteo API → Kafka Producer → Kafka Topic → Kafka Consumer → SQLite
```

**Tasks:**
1. `check_open_meteo_api` — verifica que la API responde
2. `check_kafka_connectivity` — verifica broker y topic
3. `validate_sqlite_ingestion` — confirma datos recientes en SQLite
4. `check_kafka_consumer_lag` — mide lag del consumer group
5. `pipeline_status_report` — reporte final de salud
""",
) as dag:

    # ── Task Group: Health Checks ─────────────────────────────────────────
    @task_group(group_id="health_checks")
    def health_checks():

        @task(task_id="check_open_meteo_api")
        def check_open_meteo_api():
            """
            Verifica que Open-Meteo responde con datos válidos.
            Sin API key — solo coordenadas.
            """
            url = "https://api.open-meteo.com/v1/forecast"
            params = {
                "latitude":  WEATHER_LATITUDE,
                "longitude": WEATHER_LONGITUDE,
                "current":   "temperature_2m,relative_humidity_2m,weather_code",
                "timezone":  "auto",
            }

            try:
                response = requests.get(url, params=params, timeout=10)
                response.raise_for_status()
                data = response.json()
                current = data.get("current", {})
                temp = current.get("temperature_2m")
                print(f"✅ Open-Meteo OK | {WEATHER_CITY} | Temp: {temp}°C")
                return {"status": "ok", "city": WEATHER_CITY, "temp": temp}

            except requests.Timeout:
                raise ConnectionError("Open-Meteo API timed out after 10s")
            except requests.ConnectionError as exc:
                raise ConnectionError("No se puede alcanzar Open-Meteo") from exc
            except requests.HTTPError as exc:
                raise ConnectionError(f"Open-Meteo HTTP error: {exc}") from exc

        @task(task_id="check_kafka_connectivity")
        def check_kafka_connectivity():
            """
            Verifica que Kafka está alcanzable y el topic existe.
            Lo crea si no existe.
            """
            from confluent_kafka.admin import AdminClient, NewTopic
            from confluent_kafka import KafkaException

            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})

            try:
                metadata   = admin.list_topics(timeout=10)
                all_topics = list(metadata.topics.keys())

                if KAFKA_TOPIC not in all_topics:
                    print(f"⚠️  Topic '{KAFKA_TOPIC}' no existe — creando...")
                    futures = admin.create_topics([
                        NewTopic(KAFKA_TOPIC, num_partitions=3, replication_factor=1)
                    ])
                    for topic_name, future in futures.items():
                        try:
                            future.result()
                            print(f"✅ Topic '{topic_name}' creado")
                        except Exception as exc:
                            if "TopicExistsException" not in str(exc):
                                raise

                print(f"✅ Kafka OK | {KAFKA_BOOTSTRAP} | topic: {KAFKA_TOPIC}")
                return {"status": "ok", "broker": KAFKA_BOOTSTRAP, "topic": KAFKA_TOPIC}

            except KafkaException as exc:
                raise ConnectionError(f"Kafka error: {exc}") from exc

        check_open_meteo_api()
        check_kafka_connectivity()

    # ── Task Group: Data Validation ───────────────────────────────────────
    @task_group(group_id="data_validation")
    def data_validation():

        @task(task_id="validate_sqlite_ingestion")
        def validate_sqlite_ingestion():
            """
            Verifica que SQLite tiene datos recientes (< 10 min).
            Si no hay datos, el pipeline está atascado.
            """
            import sqlite3

            try:
                conn = sqlite3.connect(f"file:{SQLITE_PATH}?mode=ro", uri=True, timeout=5)
            except Exception as exc:
                print(f"⚠️  SQLite no accesible: {exc}")
                raise AirflowSkipException("SQLite no listo aún") from exc

            try:
                total = conn.execute(
                    "SELECT COUNT(*) FROM weather_events"
                ).fetchone()[0]

                cutoff = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
                recent = conn.execute(
                    "SELECT COUNT(*) FROM weather_events WHERE event_timestamp > ?",
                    [cutoff]
                ).fetchone()[0]

                latest = conn.execute("""
                    SELECT city, temp_celsius, weather_main, event_timestamp
                    FROM weather_events
                    ORDER BY event_timestamp DESC LIMIT 1
                """).fetchone()

                conn.close()

                if total == 0:
                    raise ValueError("SQLite no tiene eventos — pipeline no está ingiriendo")

                if recent == 0:
                    raise ValueError(
                        f"Sin eventos en últimos 10 min (total: {total}). "
                        "Producer o consumer pueden estar caídos."
                    )

                print(f"✅ SQLite OK | Total: {total} | Últimos 10min: {recent}")
                if latest:
                    print(f"   Último: {latest[0]} | {latest[1]}°C | {latest[2]} | {latest[3]}")

                return {"status": "ok", "total_rows": total, "recent_rows": recent}

            except Exception:
                conn.close()
                raise

        @task(task_id="check_kafka_consumer_lag")
        def check_kafka_consumer_lag():
            """
            Mide el consumer lag del grupo principal.
            Lag alto = consumer cayendo atrás del producer.
            """
            from confluent_kafka import Consumer, TopicPartition
            from confluent_kafka.admin import AdminClient

            admin    = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
            consumer = Consumer({
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "group.id":          "airflow-lag-monitor",
            })

            try:
                metadata = admin.list_topics(topic=KAFKA_TOPIC, timeout=10)

                if KAFKA_TOPIC not in metadata.topics:
                    print(f"⚠️  Topic {KAFKA_TOPIC} no encontrado — saltando lag check")
                    raise AirflowSkipException("Topic no encontrado")

                total_lag = 0
                for pid in metadata.topics[KAFKA_TOPIC].partitions:
                    tp = TopicPartition(KAFKA_TOPIC, pid)
                    low, high = consumer.get_watermark_offsets(tp, timeout=5)
                    lag = max(0, high - low)
                    total_lag += lag
                    print(f"   Partition {pid}: offsets {low}→{high} | lag: {lag}")

                consumer.close()
                print(f"✅ Lag total: {total_lag} mensajes")

                if total_lag > 1000:
                    print(f"⚠️  ALERTA: lag alto ({total_lag})")

                return {"status": "ok", "total_lag": total_lag}

            except AirflowSkipException:
                raise
            except Exception:
                consumer.close()
                raise

        validate_sqlite_ingestion()
        check_kafka_consumer_lag()

    # ── Report ────────────────────────────────────────────────────────────
    @task(task_id="pipeline_status_report")
    def pipeline_status_report(**context):
        """Reporte final de salud del pipeline."""
        ti = context["task_instance"]

        checks = [
            ("Open-Meteo API",     "health_checks.check_open_meteo_api"),
            ("Kafka",              "health_checks.check_kafka_connectivity"),
            ("SQLite Ingestion",   "data_validation.validate_sqlite_ingestion"),
            ("Consumer Lag",       "data_validation.check_kafka_consumer_lag"),
        ]

        print("=" * 55)
        print("  WEATHER PIPELINE STATUS REPORT")
        print(f"  {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC")
        print("=" * 55)

        all_ok = True
        for label, task_id in checks:
            result = ti.xcom_pull(task_ids=task_id)
            status = result.get("status", "unknown") if result else "no_data"
            icon   = "✅" if status == "ok" else "⚠️ "
            if status != "ok":
                all_ok = False
            print(f"  {icon} {label}: {status}")

        print("-" * 55)
        overall = "✅ HEALTHY" if all_ok else "⚠️  DEGRADED"
        print(f"  OVERALL: {overall}")
        print("=" * 55)

        return {"overall_status": "healthy" if all_ok else "degraded"}

    # ── Wire-up ───────────────────────────────────────────────────────────
    hc     = health_checks()
    dv     = data_validation()
    report = pipeline_status_report()

    hc >> dv >> report