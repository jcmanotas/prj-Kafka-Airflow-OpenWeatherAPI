"""
Weather Platform Dashboard
==========================
Real-time monitoring UI for the weather data pipeline.

Features:
- Auto-refresh every 30 seconds
- KPI cards (latest metrics)
- Temperature trend chart (last 2 hours)
- Humidity trend chart
- Weather events table
- Pipeline health indicator
"""

import os
import time
from datetime import datetime, timezone, timedelta

import sqlite3
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

SQLITE_PATH = os.getenv("SQLITE_PATH", "/data/weather.sqlite")
REFRESH_SECONDS = 30

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Weather Data Platform",
    page_icon="🌤️",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── Custom CSS ────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    .metric-card {
        background-color: #1e1e2e;
        border-radius: 12px;
        padding: 20px;
        border: 1px solid #313244;
    }
    .status-badge-ok {
        background: #a6e3a1;
        color: #1e1e2e;
        padding: 4px 12px;
        border-radius: 20px;
        font-size: 13px;
        font-weight: 600;
    }
    .status-badge-warn {
        background: #f9e2af;
        color: #1e1e2e;
        padding: 4px 12px;
        border-radius: 20px;
        font-size: 13px;
        font-weight: 600;
    }
    .status-badge-err {
        background: #f38ba8;
        color: #1e1e2e;
        padding: 4px 12px;
        border-radius: 20px;
        font-size: 13px;
        font-weight: 600;
    }
    h1 { font-size: 1.8rem !important; }
</style>
""", unsafe_allow_html=True)


# ── SQLite helpers ───────────────────────────────────────────────────────────
def query(sql: str, params: list = None) -> pd.DataFrame:
    """
    SQLite con WAL mode: soporta múltiples lectores concurrentes.
    Sin conflictos de lock con el consumer.
    """
    if not os.path.exists(SQLITE_PATH):
        return pd.DataFrame()
    try:
        conn = sqlite3.connect(f"file:{SQLITE_PATH}?mode=ro", uri=True, timeout=5)
        df   = pd.read_sql_query(sql, conn, params=params or [])
        conn.close()
        return df
    except Exception as e:
        st.warning(f"Query error: {e}")
        return pd.DataFrame()


# ── Data fetchers ─────────────────────────────────────────────────────────────
def get_latest_event() -> dict:
    df = query("""
        SELECT *
        FROM weather_events
        ORDER BY event_timestamp DESC
        LIMIT 1
    """)
    if df.empty:
        return {}
    return df.iloc[0].to_dict()


def get_last_n_hours(hours: int = 2) -> pd.DataFrame:
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
    return query("""
        SELECT
            event_timestamp,
            city,
            temp_celsius,
            temp_feels_like,
            humidity_pct,
            wind_speed_mps,
            weather_main,
            pressure_hpa
        FROM weather_events
        WHERE event_timestamp > ?
        ORDER BY event_timestamp ASC
    """, [cutoff])


def get_hourly_averages() -> pd.DataFrame:
    return query("""
        SELECT
            strftime('%Y-%m-%d %H:00:00', event_timestamp) AS hour,
            ROUND(AVG(temp_celsius), 2)   AS avg_temp,
            ROUND(AVG(humidity_pct), 2)   AS avg_humidity,
            ROUND(AVG(wind_speed_mps), 2) AS avg_wind,
            COUNT(*)                       AS event_count
        FROM weather_events
        WHERE event_timestamp > datetime('now', '-24 hours')
        GROUP BY 1
        ORDER BY 1 DESC
        LIMIT 24
    """)


def get_total_stats() -> dict:
    row = query("""
        SELECT
            COUNT(*)                    AS total_events,
            COUNT(DISTINCT city)        AS cities,
            MIN(event_timestamp)        AS first_event,
            MAX(event_timestamp)        AS last_event,
            ROUND(AVG(temp_celsius), 2) AS avg_temp_all_time
        FROM weather_events
    """)
    if row.empty:
        return {}
    return row.iloc[0].to_dict()


def get_pipeline_health() -> str:
    """
    Simple health check: is there data from the last 2 minutes?
    """
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat()
    df = query(
        "SELECT COUNT(*) AS cnt FROM weather_events WHERE event_timestamp > ?",
        [cutoff]
    )
    if df.empty or df.iloc[0]["cnt"] == 0:
        return "stale"
    return "healthy"


# ── UI Components ─────────────────────────────────────────────────────────────
def render_header(health: str, latest: dict):
    col1, col2 = st.columns([3, 1])

    with col1:
        city_display = latest.get("city", "—")
        country_display = latest.get("country", "")
        st.title(f"🌤️ Weather Data Platform — {city_display}, {country_display}")

    with col2:
        st.markdown("<br>", unsafe_allow_html=True)
        if health == "healthy":
            st.markdown('<span class="status-badge-ok">● PIPELINE LIVE</span>', unsafe_allow_html=True)
        elif health == "stale":
            st.markdown('<span class="status-badge-warn">⚠ DATA STALE</span>', unsafe_allow_html=True)
        else:
            st.markdown('<span class="status-badge-err">✗ PIPELINE DOWN</span>', unsafe_allow_html=True)

    ts = latest.get("event_timestamp", "—")
    st.caption(f"Last event: {ts}  |  Auto-refresh: every {REFRESH_SECONDS}s  |  SQLite: `{SQLITE_PATH}`")


def render_kpi_row(latest: dict, stats: dict):
    c1, c2, c3, c4, c5, c6 = st.columns(6)

    def safe(val, fmt="{}", suffix=""):
        if val is None or val != val:  # NaN check
            return "—"
        return fmt.format(round(float(val), 1)) + suffix

    c1.metric("🌡️ Temperature",   safe(latest.get("temp_celsius"), "{}°C"))
    c2.metric("🤔 Feels Like",     safe(latest.get("temp_feels_like"), "{}°C"))
    c3.metric("💧 Humidity",       safe(latest.get("humidity_pct"), "{}%"))
    c4.metric("💨 Wind",           safe(latest.get("wind_speed_mps"), "{} m/s"))
    c5.metric("🌡 Pressure",       safe(latest.get("pressure_hpa"), "{} hPa"))
    c6.metric("☁️ Cloud Cover",    safe(latest.get("cloudiness_pct"), "{}%"))

    st.divider()

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("📦 Total Events",    str(int(stats.get("total_events", 0))))
    c2.metric("🌆 Cities Tracked", str(int(stats.get("cities", 0))))
    c3.metric("🌥️ Weather",        str(latest.get("weather_main", "—")))
    c4.metric("📊 Avg Temp (all)",  safe(stats.get("avg_temp_all_time"), "{}°C"))


def render_temperature_chart(df: pd.DataFrame):
    if df.empty:
        st.info("No data yet for temperature chart. Waiting for pipeline...")
        return

    fig = go.Figure()

    fig.add_trace(go.Scatter(
        x=df["event_timestamp"],
        y=df["temp_celsius"],
        mode="lines+markers",
        name="Temperature °C",
        line=dict(color="#89b4fa", width=2),
        marker=dict(size=4),
        fill="tozeroy",
        fillcolor="rgba(137,180,250,0.1)",
    ))

    fig.add_trace(go.Scatter(
        x=df["event_timestamp"],
        y=df["temp_feels_like"],
        mode="lines",
        name="Feels Like °C",
        line=dict(color="#cba6f7", width=1.5, dash="dot"),
    ))

    fig.update_layout(
        title="Temperature (Last 2 Hours)",
        xaxis_title="Time",
        yaxis_title="°C",
        template="plotly_dark",
        height=350,
        legend=dict(orientation="h", y=1.1),
        margin=dict(l=0, r=0, t=40, b=0),
    )
    st.plotly_chart(fig, use_container_width=True)


def render_humidity_wind_chart(df: pd.DataFrame):
    if df.empty:
        return

    fig = go.Figure()

    fig.add_trace(go.Bar(
        x=df["event_timestamp"],
        y=df["humidity_pct"],
        name="Humidity %",
        marker_color="#89dceb",
        opacity=0.8,
    ))

    fig.add_trace(go.Scatter(
        x=df["event_timestamp"],
        y=df["wind_speed_mps"],
        mode="lines+markers",
        name="Wind m/s",
        yaxis="y2",
        line=dict(color="#fab387", width=2),
    ))

    fig.update_layout(
        title="Humidity & Wind Speed (Last 2 Hours)",
        xaxis_title="Time",
        yaxis=dict(title="Humidity %", range=[0, 100]),
        yaxis2=dict(title="Wind m/s", overlaying="y", side="right"),
        template="plotly_dark",
        height=350,
        legend=dict(orientation="h", y=1.1),
        margin=dict(l=0, r=0, t=40, b=0),
    )
    st.plotly_chart(fig, use_container_width=True)


def render_events_table(df: pd.DataFrame):
    if df.empty:
        st.info("No events in the last 2 hours.")
        return

    display_cols = [
        "event_timestamp", "city", "temp_celsius", "temp_feels_like",
        "humidity_pct", "wind_speed_mps", "weather_main",
    ]
    available = [c for c in display_cols if c in df.columns]
    table_df = df[available].copy().sort_values("event_timestamp", ascending=False).head(50)

    # Rename for display
    table_df.columns = [
        c.replace("_celsius", " (°C)").replace("_pct", " (%)").replace("_mps", " (m/s)")
        .replace("_", " ").title()
        for c in table_df.columns
    ]

    st.dataframe(table_df, use_container_width=True, hide_index=True)


def render_hourly_table(df: pd.DataFrame):
    if df.empty:
        return
    st.dataframe(
        df.rename(columns={
            "hour": "Hour (UTC)", "avg_temp": "Avg Temp °C",
            "avg_humidity": "Avg Humidity %", "avg_wind": "Avg Wind m/s",
            "event_count": "Events",
        }),
        use_container_width=True,
        hide_index=True,
    )


# ── Main render ───────────────────────────────────────────────────────────────
def main():
    # Auto-refresh placeholder
    refresh_placeholder = st.empty()

    # Load data
    with st.spinner("Loading pipeline data..."):
        latest    = get_latest_event()
        df_recent = get_last_n_hours(hours=2)
        df_hourly = get_hourly_averages()
        stats     = get_total_stats()
        health    = get_pipeline_health()

    if not latest:
        db_exists = os.path.exists(SQLITE_PATH)
        if not db_exists:
            st.info(f"⏳ Esperando que el consumer cree la base de datos en {SQLITE_PATH}...")
        else:
            st.info("⏳ Base de datos encontrada pero sin eventos aún. El consumer está procesando...")
        st.markdown("""
**Verifica en tu terminal:**
```bash
docker logs weather-consumer -f
docker logs weather-producer -f
```
""")
        time.sleep(5)
        st.rerun()
        return


    # Render sections
    render_header(health, latest)
    render_kpi_row(latest, stats)

    col1, col2 = st.columns(2)
    with col1:
        render_temperature_chart(df_recent)
    with col2:
        render_humidity_wind_chart(df_recent)

    st.subheader("📋 Recent Events")
    render_events_table(df_recent)

    st.subheader("📊 Hourly Averages (24h)")
    render_hourly_table(df_hourly)

    # Auto-refresh countdown
    st.caption(f"⏱️ Refreshing in {REFRESH_SECONDS}s...")
    time.sleep(REFRESH_SECONDS)
    st.rerun()


if __name__ == "__main__":
    main()