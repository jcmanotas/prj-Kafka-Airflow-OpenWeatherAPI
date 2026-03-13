"""
Weather Consumer
================
Lee eventos de Kafka, valida schema con Pydantic, persiste en SQLite.

SQLite en WAL mode permite múltiples lectores concurrentes (Streamlit)
mientras el consumer escribe — sin conflictos de lock entre containers.
"""

import json
import os
import signal
import sqlite3
from typing import Optional

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv
from pydantic import BaseModel, ValidationError, field_validator

load_dotenv()

# ── Logging ───────────────────────────────────────────────────────────────────
structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer(),
    ]
)
log = structlog.get_logger()

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC             = os.getenv("KAFKA_TOPIC", "weather_events")
KAFKA_CONSUMER_GROUP    = os.getenv("KAFKA_CONSUMER_GROUP", "weather_consumer_group")
SQLITE_PATH             = os.getenv("SQLITE_PATH", "/data/weather.sqlite")
BATCH_COMMIT_SIZE       = 10
POLL_TIMEOUT_SECONDS    = 1.0

# ── Graceful shutdown ─────────────────────────────────────────────────────────
_shutdown_requested = False

def handle_shutdown(signum, frame):
    global _shutdown_requested
    log.info("shutdown_signal_received", signal=signum)
    _shutdown_requested = True

signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT,  handle_shutdown)

# ── Schema ────────────────────────────────────────────────────────────────────
DDL = """
CREATE TABLE IF NOT EXISTS weather_events (
    event_id           TEXT PRIMARY KEY,
    event_timestamp    TEXT NOT NULL,
    schema_version     TEXT,
    source             TEXT,
    ingested_at        TEXT DEFAULT (datetime('now')),
    city               TEXT NOT NULL,
    country            TEXT,
    latitude           REAL,
    longitude          REAL,
    weather_main       TEXT,
    weather_desc       TEXT,
    weather_icon       TEXT,
    temp_celsius       REAL,
    temp_feels_like    REAL,
    temp_min           REAL,
    temp_max           REAL,
    pressure_hpa       REAL,
    humidity_pct       REAL,
    visibility_m       REAL,
    wind_speed_mps     REAL,
    wind_direction_deg REAL,
    cloudiness_pct     REAL,
    sunrise_utc        INTEGER,
    sunset_utc         INTEGER
);
CREATE INDEX IF NOT EXISTS idx_city    ON weather_events(city);
CREATE INDEX IF NOT EXISTS idx_ts      ON weather_events(event_timestamp);
CREATE INDEX IF NOT EXISTS idx_city_ts ON weather_events(city, event_timestamp);
"""

INSERT_SQL = """
INSERT OR IGNORE INTO weather_events
    (event_id, event_timestamp, schema_version, source,
     city, country, latitude, longitude,
     weather_main, weather_desc, weather_icon,
     temp_celsius, temp_feels_like, temp_min, temp_max,
     pressure_hpa, humidity_pct, visibility_m,
     wind_speed_mps, wind_direction_deg, cloudiness_pct,
     sunrise_utc, sunset_utc)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
"""

# ── Pydantic model ────────────────────────────────────────────────────────────
class WeatherEvent(BaseModel):
    model_config = {"arbitrary_types_allowed": True}

    event_id:           str
    event_timestamp:    str
    schema_version:     str
    source:             str
    city:               str
    country:            str
    latitude:           Optional[float] = None
    longitude:          Optional[float] = None
    weather_main:       str
    weather_desc:       str
    weather_icon:       str
    temp_celsius:       Optional[float] = None
    temp_feels_like:    Optional[float] = None
    temp_min:           Optional[float] = None
    temp_max:           Optional[float] = None
    pressure_hpa:       Optional[float] = None
    humidity_pct:       Optional[float] = None
    visibility_m:       Optional[float] = None
    wind_speed_mps:     Optional[float] = None
    wind_direction_deg: Optional[float] = None
    cloudiness_pct:     Optional[float] = None
    sunrise_utc:        Optional[int]   = None
    sunset_utc:         Optional[int]   = None

    @field_validator("temp_celsius", mode="before")
    @classmethod
    def validate_temp(cls, v):
        if v is None:
            return v
        v = float(v)
        if not (-100 < v < 100):
            raise ValueError(f"Temperature {v}°C fuera de rango")
        return v


# ── SQLite helpers ────────────────────────────────────────────────────────────
def get_connection() -> sqlite3.Connection:
    """
    Abre conexión SQLite con WAL mode.
    WAL = Write-Ahead Log: permite un writer + múltiples lectores simultáneos.
    """
    os.makedirs(os.path.dirname(SQLITE_PATH), exist_ok=True)
    conn = sqlite3.connect(SQLITE_PATH, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_db():
    """Crea la tabla e índices si no existen. Se llama una sola vez al arrancar."""
    conn = get_connection()
    conn.executescript(DDL)
    conn.commit()
    conn.close()
    log.info("sqlite_ready", path=SQLITE_PATH)


def insert_event(event: WeatherEvent) -> bool:
    """
    Inserta un evento. INSERT OR IGNORE garantiza idempotencia por event_id.
    Abre y cierra la conexión por cada inserción para no bloquear a Streamlit.
    """
    try:
        conn = get_connection()
        cur  = conn.execute(INSERT_SQL, (
            event.event_id, event.event_timestamp, event.schema_version, event.source,
            event.city, event.country, event.latitude, event.longitude,
            event.weather_main, event.weather_desc, event.weather_icon,
            event.temp_celsius, event.temp_feels_like, event.temp_min, event.temp_max,
            event.pressure_hpa, event.humidity_pct, event.visibility_m,
            event.wind_speed_mps, event.wind_direction_deg, event.cloudiness_pct,
            event.sunrise_utc, event.sunset_utc,
        ))
        inserted = cur.rowcount > 0
        conn.commit()
        conn.close()
        return inserted
    except Exception as e:
        log.error("sqlite_insert_error", error=str(e), event_id=event.event_id)
        raise


# ── Kafka consumer ────────────────────────────────────────────────────────────
def create_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers":  KAFKA_BOOTSTRAP_SERVERS,
        "group.id":           KAFKA_CONSUMER_GROUP,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })


# ── Main loop ─────────────────────────────────────────────────────────────────
def run():
    log.info("consumer_starting",
             topic=KAFKA_TOPIC, broker=KAFKA_BOOTSTRAP_SERVERS, sqlite_path=SQLITE_PATH)

    init_db()

    consumer = create_consumer()
    consumer.subscribe([KAFKA_TOPIC])

    processed = skipped = failed = batch_counter = 0

    try:
        while not _shutdown_requested:
            msg = consumer.poll(timeout=POLL_TIMEOUT_SECONDS)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    log.debug("partition_eof", partition=msg.partition())
                else:
                    log.error("kafka_error", error=str(msg.error()))
                    raise KafkaException(msg.error())
                continue

            try:
                raw   = json.loads(msg.value().decode("utf-8"))
                event = WeatherEvent(**raw)

                if insert_event(event):
                    processed += 1
                    log.info("event_persisted",
                             event_id=event.event_id,
                             city=event.city,
                             temp=event.temp_celsius,
                             total_processed=processed)
                else:
                    skipped += 1
                    log.debug("event_duplicate_skipped", event_id=event.event_id)

            except ValidationError as e:
                failed += 1
                log.error("schema_validation_failed", error=str(e), offset=msg.offset())
            except json.JSONDecodeError as e:
                failed += 1
                log.error("json_decode_failed", error=str(e), offset=msg.offset())
            except Exception as e:
                failed += 1
                log.error("processing_error", error=str(e), error_type=type(e).__name__)

            batch_counter += 1
            if batch_counter >= BATCH_COMMIT_SIZE:
                consumer.commit(asynchronous=False)
                batch_counter = 0
                log.debug("offsets_committed", batch_size=BATCH_COMMIT_SIZE)

    except KeyboardInterrupt:
        log.info("keyboard_interrupt")
    finally:
        if batch_counter > 0:
            consumer.commit(asynchronous=False)
        consumer.close()
        log.info("consumer_stopped",
                 total_processed=processed, total_skipped=skipped, total_failed=failed)


if __name__ == "__main__":
    run()