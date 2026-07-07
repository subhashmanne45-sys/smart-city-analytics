"""
Pollution Data Producer
--------------------------
Publishes air quality events to the Kafka topic defined by TOPIC_POLLUTION.

By default (USE_MOCK_DATA=true) this generates simulated air quality data.
To use a real API, set USE_MOCK_DATA=false and provide POLLUTION_API_KEY
(e.g. from WAQI: https://aqicn.org/api/).
"""

import json
import random
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from config import Config


def get_producer():
    return KafkaProducer(
        bootstrap_servers=Config.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def fetch_mock_pollution_data(location):
    """Generate simulated pollution data, with occasional surge events."""
    pm25 = round(random.uniform(10, 90), 1)
    pm10 = round(pm25 * random.uniform(1.2, 1.8), 1)
    co = round(random.uniform(0.2, 2.0), 2)
    no2 = round(random.uniform(10, 60), 1)

    # ~5% chance of a pollution surge for anomaly testing
    if random.random() < 0.05:
        pm25 = round(random.uniform(150, 300), 1)
        pm10 = round(pm25 * 1.5, 1)
        no2 = round(random.uniform(80, 150), 1)

    return {
        "location": location["name"],
        "latitude": location["lat"],
        "longitude": location["lon"],
        "pm25": pm25,
        "pm10": pm10,
        "co_ppm": co,
        "no2_ppb": no2,
        "event_time": datetime.now(timezone.utc).isoformat(),
    }


def fetch_real_pollution_data(location):
    """Fetch live air quality data from the WAQI API."""
    url = (
        f"https://api.waqi.info/feed/geo:{location['lat']};{location['lon']}/"
        f"?token={Config.POLLUTION_API_KEY}"
    )
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    payload = resp.json()

    iaqi = payload.get("data", {}).get("iaqi", {})
    return {
        "location": location["name"],
        "latitude": location["lat"],
        "longitude": location["lon"],
        "pm25": iaqi.get("pm25", {}).get("v", 0.0),
        "pm10": iaqi.get("pm10", {}).get("v", 0.0),
        "co_ppm": iaqi.get("co", {}).get("v", 0.0),
        "no2_ppb": iaqi.get("no2", {}).get("v", 0.0),
        "event_time": datetime.now(timezone.utc).isoformat(),
    }


def run(interval_seconds=10):
    producer = get_producer()
    print(f"[pollution_producer] Publishing to topic '{Config.TOPIC_POLLUTION}' "
          f"every {interval_seconds}s (mock_data={Config.USE_MOCK_DATA})")

    try:
        while True:
            for location in Config.LOCATIONS:
                try:
                    if Config.USE_MOCK_DATA:
                        data = fetch_mock_pollution_data(location)
                    else:
                        data = fetch_real_pollution_data(location)
                except Exception as e:
                    print(f"[pollution_producer] Error fetching data for "
                          f"{location['name']}: {e}")
                    continue

                producer.send(Config.TOPIC_POLLUTION, value=data)
                print(f"[pollution_producer] Sent: {data}")

            producer.flush()
            time.sleep(interval_seconds)
    except KeyboardInterrupt:
        print("[pollution_producer] Stopping...")
    finally:
        producer.close()


if __name__ == "__main__":
    run()
