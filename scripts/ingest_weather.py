#!/usr/bin/env python3
"""
GridWeather: Ingest daily weather from Open-Meteo Archive API -> RAW.WEATHER_DAILY.

Environment variables:
    WEATHER_LAT, WEATHER_LON      - target location (defaults: Winnipeg)
    WEATHER_START_DATE            - YYYY-MM-DD (default: 30 days ago)
    WEATHER_END_DATE              - YYYY-MM-DD (default: today)
    DB2_HOST, DB2_PORT, DB2_DATABASE, DB2_USER, DB2_PASSWORD
"""
import os
import sys
import logging
from datetime import date, timedelta

import requests
import ibm_db

from db2_utils import get_connection, row_exists, insert_row

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("ingest_weather")

OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"

DAILY_PARAMS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "snowfall_sum",
    "wind_speed_10m_max",
]


def fetch_weather(lat: float, lon: float, start: str, end: str) -> dict:
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": start,
        "end_date": end,
        "daily": ",".join(DAILY_PARAMS),
        "timezone": "America/Winnipeg",
    }
    log.info("GET %s params=%s", OPEN_METEO_URL, params)
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    if "daily" not in payload or not payload["daily"].get("time"):
        raise RuntimeError(f"Unexpected Open-Meteo response: {payload}")
    return payload["daily"]


def main() -> int:
    lat = float(os.getenv("WEATHER_LAT", "49.8951"))
    lon = float(os.getenv("WEATHER_LON", "-97.1384"))
    end = os.getenv("WEATHER_END_DATE", date.today().isoformat())
    start = os.getenv(
        "WEATHER_START_DATE",
        (date.today() - timedelta(days=30)).isoformat(),
    )
    log.info("Fetching weather %s -> %s at (%s, %s)", start, end, lat, lon)

    daily = fetch_weather(lat, lon, start, end)
    dates = daily["time"]
    log.info("Received %d days from Open-Meteo", len(dates))

    conn = get_connection()
    try:
        inserted = 0
        skipped = 0
        for i, d in enumerate(dates):
            if row_exists(conn, "RAW.WEATHER_DAILY", "record_date", d):
                skipped += 1
                continue
            insert_row(
                conn,
                "RAW.WEATHER_DAILY",
                [
                    "record_date", "temp_max_c", "temp_min_c",
                    "precipitation_mm", "snowfall_cm", "wind_max_kmh",
                ],
                [
                    d,
                    daily["temperature_2m_max"][i],
                    daily["temperature_2m_min"][i],
                    daily["precipitation_sum"][i],
                    daily["snowfall_sum"][i],
                    daily["wind_speed_10m_max"][i],
                ],
            )
            inserted += 1
        log.info("Inserted %d, skipped %d (already present)", inserted, skipped)
    finally:
        ibm_db.close(conn)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:
        log.exception("ingest_weather failed: %s", e)
        sys.exit(1)