"""
Weather Data Producer
-----------------------
Publishes weather events to the Kafka topic defined by TOPIC_WEATHER.

By default (USE_MOCK_DATA=true) this generates simulated weather data.
To use a real API, set USE_MOCK_DATA=false and provide WEATHER_API_KEY
(e.g. from OpenWeatherMap: https://openweathermap.org/api).
"""

import json
import random
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from config import Config

CONDITIONS = ["Clear", "Cloudy", "Rain", "Thunderstorm", "Fog", "Drizzle"]


def get_producer():
    return KafkaProducer(
        bootstrap_servers=Config.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def fetch_mock_weather_data(location):
    """Generate simulated weather data, with occasional extreme events."""
    condition = random.choices(
        CONDITIONS, weights=[40, 25, 20, 5, 5, 5], k=1
    )[0]

    rainfall = 0.0
    if condition in ("Rain", "Drizzle"):
        rainfall = round(random.uniform(1, 15), 1)
    elif condition == "Thunderstorm":
        rainfall = round(random.uniform(15, 50), 1)

    # ~5% chance of an extreme weather spike for anomaly testing
    if random.random() < 0.05:
        condition = "Thunderstorm"
        rainfall = round(random.uniform(40, 80), 1)

    return {
        "location": location["name"],
        "latitude": location["lat"],
        "longitude": location["lon"],
        "temperature_c": round(random.uniform(20, 42), 1),
        "humidity_pct": round(random.uniform(30, 95), 1),
        "wind_speed_kmph": round(random.uniform(2, 40), 1),
        "rainfall_mm": rainfall,
        "condition": condition,
        "event_time": datetime.now(timezone.utc).isoformat(),
    }


def fetch_real_weather_data(location):
    """Fetch live weather data from OpenWeatherMap."""
    url = (
        "https://api.openweathermap.org/data/2.5/weather"
        f"?lat={location['lat']}&lon={location['lon']}"
        f"&appid={Config.WEATHER_API_KEY}&units=metric"
    )
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    payload = resp.json()

    return {
        "location": location["name"],
        "latitude": location["lat"],
        "longitude": location["lon"],
        "temperature_c": payload["main"]["temp"],
        "humidity_pct": payload["main"]["humidity"],
        "wind_speed_kmph": payload["wind"]["speed"] * 3.6,  # m/s -> km/h
        "rainfall_mm": payload.get("rain", {}).get("1h", 0.0),
        "condition": payload["weather"][0]["main"],
        "event_time": datetime.now(timezone.utc).isoformat(),
    }


def run(interval_seconds=10):
    producer = get_producer()
    print(f"[weather_producer] Publishing to topic '{Config.TOPIC_WEATHER}' "
          f"every {interval_seconds}s (mock_data={Config.USE_MOCK_DATA})")

    try:
        while True:
            for location in Config.LOCATIONS:
                try:
                    if Config.USE_MOCK_DATA:
                        data = fetch_mock_weather_data(location)
                    else:
                        data = fetch_real_weather_data(location)
                except Exception as e:
                    print(f"[weather_producer] Error fetching data for "
                          f"{location['name']}: {e}")
                    continue

                producer.send(Config.TOPIC_WEATHER, value=data)
                print(f"[weather_producer] Sent: {data}")

            producer.flush()
            time.sleep(interval_seconds)
    except KeyboardInterrupt:
        print("[weather_producer] Stopping...")
    finally:
        producer.close()


if __name__ == "__main__":
    run()
