"""
weather_producer.py
--------------------
Fetches real-time weather for Bangalore using Open-Meteo API.
Completely free — no API key, no signup required.

API docs: https://open-meteo.com/en/docs
Kafka topic: bangalore-weather
Poll interval: 10 minutes (weather doesn't change faster)
"""

import json
import time
import os
from datetime import datetime, timezone
from dotenv import load_dotenv
from confluent_kafka import Producer
from loguru import logger
import requests
from tenacity import retry, stop_after_attempt, wait_exponential

load_dotenv()

KAFKA_BROKER   = os.getenv("KAFKA_BROKER", "localhost:29092")
TOPIC          = "bangalore-weather"
POLL_INTERVAL  = 600  # 10 minutes

# Bangalore coordinates
BANGALORE_LAT  = 12.9716
BANGALORE_LON  = 77.5946

# Open-Meteo weather code descriptions
WEATHER_CODES = {
    0:  "Clear sky",
    1:  "Mainly clear", 2: "Partly cloudy", 3: "Overcast",
    45: "Fog", 48: "Icy fog",
    51: "Light drizzle", 53: "Moderate drizzle", 55: "Dense drizzle",
    61: "Slight rain", 63: "Moderate rain", 65: "Heavy rain",
    71: "Slight snow", 73: "Moderate snow", 75: "Heavy snow",
    80: "Slight showers", 81: "Moderate showers", 82: "Violent showers",
    95: "Thunderstorm", 96: "Thunderstorm with hail", 99: "Heavy thunderstorm",
}

@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=30))
def fetch_weather() -> dict:
    """Fetch current weather from Open-Meteo (free, no key needed)."""
    url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={BANGALORE_LAT}"
        f"&longitude={BANGALORE_LON}"
        "&current=temperature_2m,relative_humidity_2m,precipitation,"
        "weather_code,wind_speed_10m,surface_pressure"
        "&timezone=Asia/Kolkata"
        "&forecast_days=1"
    )
    response = requests.get(url, timeout=15)
    response.raise_for_status()
    return response.json()

def parse_weather_event(raw: dict) -> dict:
    current = raw.get("current", {})
    weather_code = current.get("weather_code", 0)

    return {
        "event_time":       datetime.now(timezone.utc).isoformat(),
        "temperature_c":    current.get("temperature_2m"),
        "humidity_pct":     current.get("relative_humidity_2m"),
        "precipitation_mm": current.get("precipitation", 0.0),
        "wind_speed_kmh":   current.get("wind_speed_10m"),
        "pressure_hpa":     current.get("surface_pressure"),
        "weather_code":     weather_code,
        "weather_desc":     WEATHER_CODES.get(weather_code, "Unknown"),
        "is_raining":       weather_code in [51,53,55,61,63,65,80,81,82,95,96,99],
        "lat":              BANGALORE_LAT,
        "lon":              BANGALORE_LON,
        "source":           "OPEN_METEO",
    }

def create_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BROKER,
        "client.id":         "weather-producer",
        "acks":              "all",
    })

def delivery_report(err, msg):
    if err:
        logger.error(f"Weather delivery failed: {err}")
    else:
        logger.debug(f"Weather event delivered to {msg.topic()} @ offset {msg.offset()}")

def write_to_postgres(event: dict):
    """Write weather event directly to PostgreSQL."""
    import psycopg2
    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", 5432)),
            dbname=os.getenv("POSTGRES_DB", "traffic_db"),
            user=os.getenv("POSTGRES_USER", "traffic_user"),
            password=os.getenv("POSTGRES_PASSWORD", "traffic_pass")
        )
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO weather_events
                (event_time, temperature_c, humidity_pct, precipitation_mm,
                 wind_speed_kmh, weather_code, weather_desc)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (
            event["event_time"],
            event["temperature_c"],
            event["humidity_pct"],
            event["precipitation_mm"],
            event["wind_speed_kmh"],
            event["weather_code"],
            event["weather_desc"],
        ))
        conn.commit()
        cur.close()
        conn.close()
        logger.info("Weather event written to PostgreSQL")
    except Exception as e:
        logger.error(f"Failed to write weather to PostgreSQL: {e}")

def main():
    producer = create_producer()
    logger.info(f"Weather producer started | broker={KAFKA_BROKER} | topic={TOPIC}")
    logger.info(f"Polling Open-Meteo every {POLL_INTERVAL//60} minutes for Bangalore weather")

    while True:
        try:
            raw = fetch_weather()
            event = parse_weather_event(raw)

            producer.produce(
                topic=TOPIC,
                key="bangalore",
                value=json.dumps(event),
                callback=delivery_report,
            )
            producer.flush()

            # Also write directly to PostgreSQL
            write_to_postgres(event)

            logger.info(
                f"Weather | {event['weather_desc']} | "
                f"temp={event['temperature_c']}°C | "
                f"humidity={event['humidity_pct']}% | "
                f"rain={event['precipitation_mm']}mm | "
                f"wind={event['wind_speed_kmh']}km/h"
            )

        except Exception as e:
            logger.error(f"Weather fetch failed: {e}")

        time.sleep(POLL_INTERVAL)

if __name__ == "__main__":
    main()
