-- init.sql
-- Schema SQL de referencia para SQLite.
-- El consumer aplica este schema automáticamente al arrancar.
--
-- Para inspeccionar manualmente:
--     sqlite3 ./data/weather.sqlite
--     SELECT * FROM weather_events ORDER BY event_timestamp DESC LIMIT 10;

CREATE TABLE IF NOT EXISTS weather_events (
    event_id           TEXT PRIMARY KEY,
    event_timestamp    TEXT NOT NULL,
    schema_version     TEXT,
    source             TEXT,
    ingested_at        TEXT DEFAULT (datetime('now')),  -- Cuándo llegó a SQLite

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

CREATE INDEX IF NOT EXISTS idx_city ON weather_events(city);
CREATE INDEX IF NOT EXISTS idx_ts   ON weather_events(event_timestamp);
CREATE INDEX IF NOT EXISTS idx_city_ts ON weather_events(city, event_timestamp);