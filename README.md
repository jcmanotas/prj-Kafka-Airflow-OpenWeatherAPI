# 🌤️ Real-Time Weather Data Platform Workshop

> Pipeline de datos en tiempo real, completamente dockerizado. Construido con Apache Kafka, Apache Airflow, SQLite y Streamlit. Sin API key — usa Open-Meteo (open source).

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DATA PLANE (streaming)                        │
│                                                                      │
│  ┌──────────────┐    ┌───────────┐    ┌─────────────┐    ┌───────┐  │
│  │  Open-Meteo  │───▶│  Kafka    │───▶│   Kafka     │───▶│SQLite │  │
│  │  API (free)  │    │ Producer  │    │   Topic     │    │       │  │
│  └──────────────┘    └───────────┘    │weather_evts │    └───┬───┘  │
│   sin API key                         └─────────────┘        │      │
│                                                               ▼      │
│                                                        ┌──────────┐  │
│                                                        │Streamlit │  │
│                                                        │Dashboard │  │
│                                                        └──────────┘  │
└─────────────────────────────────────────────────────────────────────┘
┌─────────────────────────────────────────────────────────────────────┐
│                      CONTROL PLANE (orchestration)                   │
│                                                                      │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Apache Airflow — weather_pipeline_monitor DAG (every 5min)  │   │
│  │  ✓ API health check  ✓ Kafka check  ✓ SQLite validation      │   │
│  └──────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────┘
```

### Component Roles

| Component | Role | Why It Exists |
|-----------|------|---------------|
| **Kafka Producer** | Consulta Open-Meteo cada 30s y publica eventos JSON a Kafka | Desacopla la fuente de datos de los consumidores |
| **Apache Kafka** | Message broker — log de eventos duradero y ordenado | Permite replay, múltiples consumers, tolerancia a fallos |
| **Kafka Consumer** | Lee del topic, valida schema, escribe en SQLite | Separa la capa de ingesta de la capa de serving |
| **SQLite** | Base de datos analítica — almacenamiento columnar en archivo | Queries OLAP rápidos sin servidor |
| **Streamlit** | Dashboard en tiempo real leyendo SQLite | Monitoreo visual del pipeline y los datos |
| **Apache Airflow** | Monitorea salud del pipeline, valida frescura de datos | Control plane — el "circuit breaker" |
| **Kafka UI** | UI web para inspeccionar topics, mensajes y consumer lag | Observabilidad sin comandos CLI |

---

## Prerequisites

- Docker Desktop ≥ 24
- Docker Compose v2 (`docker compose` no `docker-compose`)
- **Sin API key** — Open-Meteo es completamente gratuito y open source

---

## Quick Start

### 1. Configurar coordenadas de tu ciudad

```bash
cp .env.example .env
```

Edita `.env` con las coordenadas de tu ciudad:
```bash
WEATHER_LATITUDE=4.6097       # Bogotá
WEATHER_LONGITUDE=-74.0817
WEATHER_CITY=Bogota
WEATHER_INTERVAL_SECONDS=30
```

Busca coordenadas en: https://www.latlong.net/

### 2. Build all containers

```bash
docker compose build
```

Expected output: ~5-10 minutes first time (downloads base images, installs deps).

### 3. Start the platform

```bash
# Start infrastructure first
docker compose up -d zookeeper kafka postgres

# Wait ~30 seconds for Kafka to be ready
sleep 30

# Start everything else
docker compose up -d
```

Or simply:
```bash
docker compose up -d
```

Docker Compose will handle the startup order via `depends_on` + healthchecks.

### 4. Verify all services are up

```bash
docker ps
```

Expected output — all containers should show `healthy` or `running`:
```
CONTAINER ID   NAME                 STATUS
xxx            weather-dashboard    Up (healthy)
xxx            weather-consumer     Up
xxx            weather-producer     Up
xxx            airflow-webserver    Up (healthy)
xxx            airflow-scheduler    Up (healthy)
xxx            airflow-init         Exited (0)
xxx            kafka-ui             Up
xxx            kafka                Up (healthy)
xxx            postgres             Up (healthy)
xxx            zookeeper            Up (healthy)
```

### 5. Access the UIs

| Service | URL | Credentials |
|---------|-----|-------------|
| **Streamlit Dashboard** | http://localhost:8501 | — |
| **Airflow** | http://localhost:8081 | admin / admin |
| **Kafka UI** | http://localhost:8080 | — |

---

## Observability & Debugging

### Watch live logs

```bash
# Producer — is it fetching weather data?
docker logs weather-producer -f

# Consumer — is it reading from Kafka and writing to SQLite?
docker logs weather-consumer -f

# Both at once
docker compose logs producer consumer -f
```

### Kafka inspection

```bash
# List topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic (partitions, replication)
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic weather_events

# Watch live messages
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic weather_events \
  --from-beginning

# Check consumer group lag
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group weather_consumer_group \
  --describe
```

### SQLite inspection

```bash
# Open SQLite CLI inside consumer container
docker exec -it weather-consumer python3 -c "
import SQLite
conn = SQLite.connect('/data/weather.SQLite', read_only=True)
print(conn.execute('SELECT COUNT(*) FROM weather_events').fetchone())
print(conn.execute('SELECT * FROM weather_events ORDER BY event_timestamp DESC LIMIT 5').df())
"
```

### Airflow

```bash
# Check scheduler health
docker logs airflow-scheduler --tail 50

# Trigger DAG manually
docker exec airflow-scheduler airflow dags trigger weather_pipeline_monitor
```

---

## Common Issues & Fixes

| Symptom | Causa | Fix |
|---------|-------|-----|
| Producer logs `Connection refused` | Kafka aún no está listo | Espera 30-60s después de `docker compose up` |
| Producer logs `HTTPError 429` | Rate limit de Open-Meteo | Aumenta `WEATHER_INTERVAL_SECONDS` a 60 |
| Coordenadas incorrectas | Lat/Lon equivocados | Verifica en https://www.latlong.net/ |
| Dashboard shows "No data" | Pipeline inicializando | Espera 1-2 min, revisa `docker logs weather-producer` |
| Airflow UI blank | Init aún corriendo | Espera que `airflow-init` termine con código 0 |
| SQLite locked error | Dos escritores | Solo el consumer escribe; Streamlit usa `read_only=True` |

---

## Project Structure

```
data-platform-workshop/
├── docker-compose.yml          # Full platform definition
├── .env.example                # Environment template (copy to .env)
├── README.md
│
├── producer/
│   ├── Dockerfile
│   └── producer.py             # Weather API → Kafka
│
├── consumer/
│   ├── Dockerfile
│   └── consumer.py             # Kafka → SQLite (with validation)
│
├── airflow/
│   ├── Dockerfile
│   └── dags/
│       └── weather_pipeline.py # Monitoring DAG
│
├── streamlit/
│   ├── Dockerfile
│   └── app.py                  # Real-time dashboard
│
└── requirements/
    ├── base.txt
    ├── producer.txt
    ├── consumer.txt
    ├── airflow.txt
    └── streamlit.txt
```

---

## Production Evolution Path

This workshop is intentionally simplified. Here's how it evolves to production scale:

### Tier 1 — Local → Distributed
```
SQLite → Apache Iceberg on S3 + Trino/StarRocks
Single Kafka broker → Confluent Cloud or AWS MSK (3+ brokers)
Local Docker → Kubernetes (EKS/GKE)
```

### Tier 2 — Medallion Architecture
```
Raw Kafka events (Bronze) → Validated events (Silver) → Aggregated metrics (Gold)
Implemented with: Flink, Spark Structured Streaming, or dbt + Airflow
```

### Tier 3 — Full Data Lakehouse
```
Kafka → Flink → Apache Iceberg → dbt → Snowflake/BigQuery
Schema Registry for contract enforcement
Kafka Connect for CDC (Change Data Capture)
```

### Cloud equivalents of each component
| Workshop Component | AWS | GCP | Azure |
|-------------------|-----|-----|-------|
| Kafka | MSK | Pub/Sub | Event Hubs |
| Airflow | MWAA | Cloud Composer | ADF |
| SQLite | Athena / Redshift | BigQuery | Synapse |
| Streamlit | ECS / App Runner | Cloud Run | Container Apps |

---

## Architecture Decisions & Tradeoffs

### Why Kafka instead of a database queue?
Kafka is a **distributed, durable, ordered log** — not just a queue. It allows:
- **Replay**: reprocess historical events without re-fetching from the API
- **Multiple consumers**: add a second consumer (e.g., ML model) without touching the producer
- **Retention**: keep 24h of raw events for debugging

### Why SQLite instead of PostgreSQL?
SQLite is optimized for **analytical queries** (aggregations, time-series analysis). PostgreSQL is OLTP. For a dashboard reading millions of rows and running GROUP BY queries, SQLite is 10-100x faster — and runs as a single file with no server needed.

### Why Airflow as a monitor instead of running the pipeline?
The producer and consumer are **long-running streaming services** — they don't fit the batch/scheduled model well. Airflow's value here is as a **health checker and circuit breaker**: it detects when data stops flowing and makes the failure visible.

### Why separate containers per service?
- **Independent scaling**: scale consumer without touching producer
- **Independent deployment**: deploy producer fix without restarting dashboard
- **Fault isolation**: consumer crash doesn't kill producer
- **Resource limits**: apply CPU/memory limits per service

---

## Teardown

```bash
# Stop all services
docker compose down

# Stop + remove volumes (wipes SQLite data)
docker compose down -v

# Remove all images
docker compose down --rmi all -v
```
