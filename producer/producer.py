"""
Weather Producer
================
Fetches weather data from Open-Meteo API (100% open source, sin API key)
y publica eventos JSON a Kafka.

Diseño:
- Sin API key ni registro — solo coordenadas lat/lon
- Structured logging (structlog) para logs legibles por máquina
- Retry con backoff exponencial (tenacity)
- Graceful shutdown via SIGTERM/SIGINT
- Schema versionado con event_id y event_timestamp

Open-Meteo API docs: https://open-meteo.com/en/docs
"""

import json
import os
import signal
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import requests
import structlog
from confluent_kafka import Producer
from dotenv import load_dotenv
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log,
)

load_dotenv()

# ── Structured logging ────────────────────────────────────────────────────────
structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer(),
    ]
)
log = structlog.get_logger()

# ── Config ────────────────────────────────────────────────────────────────────
# Open-Meteo usa coordenadas lat/lon — sin API key ni registro.
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC             = os.getenv("KAFKA_TOPIC", "weather_events")
WEATHER_LATITUDE        = float(os.getenv("WEATHER_LATITUDE", "4.6097"))    # Bogotá por defecto
WEATHER_LONGITUDE       = float(os.getenv("WEATHER_LONGITUDE", "-74.0817"))
WEATHER_CITY_NAME       = os.getenv("WEATHER_CITY", "Bogota")               # Solo para logs/labels
INTERVAL_SECONDS        = int(os.getenv("WEATHER_INTERVAL_SECONDS", "30"))
API_TIMEOUT_SECONDS     = 10

# Open-Meteo endpoint — sin autenticación
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

# WMO Weather Codes → texto humano
# https://open-meteo.com/en/docs#weathervariables
WMO_CODES = {
    0: "Clear sky",
    1: "Mainly clear", 2: "Partly cloudy", 3: "Overcast",
    45: "Fog", 48: "Icy fog",
    51: "Light drizzle", 53: "Moderate drizzle", 55: "Dense drizzle",
    61: "Slight rain", 63: "Moderate rain", 65: "Heavy rain",
    71: "Slight snow", 73: "Moderate snow", 75: "Heavy snow",
    80: "Slight showers", 81: "Moderate showers", 82: "Violent showers",
    95: "Thunderstorm", 96: "Thunderstorm w/ hail", 99: "Thunderstorm w/ heavy hail",
}

# ── Graceful shutdown ─────────────────────────────────────────────────────────
_shutdown_requested = False

def handle_shutdown(signum, frame):
    global _shutdown_requested
    log.info("shutdown_signal_received", signal=signum)
    _shutdown_requested = True

signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)


# ── Kafka delivery callback ───────────────────────────────────────────────────
def delivery_callback(err, msg):
    if err:
        log.error("kafka_delivery_failed", error=str(err), topic=msg.topic())
    else:
        log.debug("kafka_delivery_success", topic=msg.topic(), offset=msg.offset())


# ── Kafka producer ────────────────────────────────────────────────────────────
def create_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 500,
        "linger.ms": 10,
        "compression.type": "snappy",
        "enable.idempotence": True,
    })


# ── Open-Meteo API call ───────────────────────────────────────────────────────
@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((requests.Timeout, requests.ConnectionError)),
    before_sleep=before_sleep_log(log, "warning"),
    reraise=True,
)
def fetch_weather(lat: float, lon: float) -> dict[str, Any]:
    """
    Llama a Open-Meteo y pide las variables actuales del clima.

    Ejemplo de URL generada:
    https://api.open-meteo.com/v1/forecast
      ?latitude=4.6097
      &longitude=-74.0817
      &current=temperature_2m,relative_humidity_2m,apparent_temperature,
               wind_speed_10m,wind_direction_10m,weather_code,
               surface_pressure,cloud_cover,precipitation
      &wind_speed_unit=ms
      &timezone=auto
    """
    params = {
        "latitude":   lat,
        "longitude":  lon,
        "current": ",".join([
            "temperature_2m",
            "relative_humidity_2m",
            "apparent_temperature",
            "precipitation",
            "weather_code",
            "surface_pressure",
            "cloud_cover",
            "wind_speed_10m",
            "wind_direction_10m",
            "wind_gusts_10m",
        ]),
        "wind_speed_unit": "ms",     # metros/segundo
        "timezone": "auto",          # detecta timezone por coordenadas
    }

    log.info("fetching_weather", lat=lat, lon=lon, city=WEATHER_CITY_NAME)
    response = requests.get(OPEN_METEO_URL, params=params, timeout=API_TIMEOUT_SECONDS)
    response.raise_for_status()
    data = response.json()

    # Open-Meteo devuelve los valores actuales bajo la key "current"
    current = data.get("current", {})
    log.info(
        "weather_fetched",
        city=WEATHER_CITY_NAME,
        temp=current.get("temperature_2m"),
        weather_code=current.get("weather_code"),
    )
    return data


# ── Transform a nuestro schema interno ───────────────────────────────────────
def transform_to_event(raw: dict[str, Any]) -> dict[str, Any]:
    """
    Convierte la respuesta de Open-Meteo en nuestro schema de evento.

    Open-Meteo respuesta:
    {
      "latitude": 4.6097,
      "longitude": -74.0817,
      "timezone": "America/Bogota",
      "current": {
        "time": "2024-01-15T14:00",
        "temperature_2m": 18.5,
        "relative_humidity_2m": 72,
        "weather_code": 3,
        ...
      }
    }

    Nuestro schema es idéntico al del taller original →
    """
    current = raw.get("current", {})
    # Open-Meteo a veces devuelve weather_code como str — forzamos int
    weather_code = int(current.get("weather_code", 0))
    weather_desc = WMO_CODES.get(weather_code, f"Code {weather_code}")
    # weather_desc siempre tiene al menos una palabra, split()[0] es seguro
    weather_main = weather_desc.split()[0]

    return {
        # --- Audit ---
        "event_id":        str(uuid.uuid4()),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "schema_version":  "1.0",
        "source":          "open_meteo_api",

        # --- Location ---
        "city":     WEATHER_CITY_NAME,
        "country":  raw.get("timezone", "unknown").split("/")[0],  # "America" de "America/Bogota"
        "latitude":  raw.get("latitude"),
        "longitude": raw.get("longitude"),

        # --- Weather state ---
        "weather_main": weather_main,
        "weather_desc": weather_desc,
        "weather_icon": str(weather_code),

        # --- Mediciones — cast explícito a float para evitar str/int mismatch ---
        "temp_celsius":        float(current["temperature_2m"])        if current.get("temperature_2m")        is not None else None,
        "temp_feels_like":     float(current["apparent_temperature"])   if current.get("apparent_temperature")  is not None else None,
        "temp_min":            None,
        "temp_max":            None,
        "pressure_hpa":        float(current["surface_pressure"])       if current.get("surface_pressure")      is not None else None,
        "humidity_pct":        float(current["relative_humidity_2m"])   if current.get("relative_humidity_2m")  is not None else None,
        "visibility_m":        None,
        "wind_speed_mps":      float(current["wind_speed_10m"])         if current.get("wind_speed_10m")        is not None else None,
        "wind_direction_deg":  float(current["wind_direction_10m"])     if current.get("wind_direction_10m")    is not None else None,
        "cloudiness_pct":      float(current["cloud_cover"])            if current.get("cloud_cover")           is not None else None,

        # --- Sun (no disponible en current endpoint) ---
        "sunrise_utc": None,
        "sunset_utc":  None,
    }


# ── Main loop ─────────────────────────────────────────────────────────────────
def run():
    log.info(
        "producer_starting",
        city=WEATHER_CITY_NAME,
        lat=WEATHER_LATITUDE,
        lon=WEATHER_LONGITUDE,
        topic=KAFKA_TOPIC,
        interval_seconds=INTERVAL_SECONDS,
        broker=KAFKA_BOOTSTRAP_SERVERS,
        api="open-meteo (no key required)",
    )

    producer = create_producer()
    events_published = 0
    errors = 0

    while not _shutdown_requested:
        try:
            raw_weather = fetch_weather(WEATHER_LATITUDE, WEATHER_LONGITUDE)
            event = transform_to_event(raw_weather)

            partition_key  = event["city"].encode("utf-8")
            message_value  = json.dumps(event).encode("utf-8")

            producer.produce(
                topic=KAFKA_TOPIC,
                key=partition_key,
                value=message_value,
                callback=delivery_callback,
            )
            producer.poll(0)
            events_published += 1

            log.info(
                "event_published",
                event_id=event["event_id"],
                city=event["city"],
                temp=event["temp_celsius"],
                humidity=event["humidity_pct"],
                weather=event["weather_desc"],
                total_published=events_published,
            )

        except requests.HTTPError as e:
            errors += 1
            log.error("api_http_error", error=str(e), status_code=e.response.status_code)

        except Exception as e:
            errors += 1
            log.error("unexpected_error", error=str(e), error_type=type(e).__name__)

        if not _shutdown_requested:
            time.sleep(INTERVAL_SECONDS)

    log.info("flushing_producer", pending=len(producer))
    producer.flush(timeout=30)
    log.info("producer_stopped", total_published=events_published, errors=errors)


if __name__ == "__main__":
    run()