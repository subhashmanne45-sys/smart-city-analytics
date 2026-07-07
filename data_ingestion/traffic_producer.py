"""
Traffic Data Producer
----------------------
Publishes traffic events to the Kafka topic defined by TOPIC_TRAFFIC.

By default (USE_MOCK_DATA=true) this generates realistic simulated traffic
data for each location in Config.LOCATIONS. To use a real traffic API,
set USE_MOCK_DATA=false and implement `fetch_real_traffic_data()` below
using your provider (e.g. TomTom Traffic API, Google Maps Roads API).
"""

import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from config import Config


def get_producer():
    return KafkaProducer(
        bootstrap_servers=Config.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def fetch_mock_traffic_data(location):
    """Generate simulated traffic data with occasional spikes for anomaly testing."""
    vehicle_count = random.randint(50, 400)
    avg_speed = round(random.uniform(10, 80), 1)

    # ~5% chance of a sudden congestion spike (for anomaly detection demo)
    if random.random() < 0.05:
        vehicle_count = random.randint(500, 900)
        avg_speed = round(random.uniform(2, 10), 1)

    return {
        "location": location["name"],
        "latitude": location["lat"],
        "longitude": location["lon"],
        "vehicle_count": vehicle_count,
        "avg_speed_kmph": avg_speed,
        "event_time": datetime.now(timezone.utc).isoformat(),
    }


def fetch_real_traffic_data(location):
    """
    TODO: Implement integration with a real traffic API.

    Example using TomTom Traffic Flow API:

        import requests
        url = (
            "https://api.tomtom.com/traffic/services/4/flowSegmentData/"
            f"absolute/10/json?point={location['lat']},{location['lon']}"
            f"&key={Config.TRAFFIC_API_KEY}"
        )
        resp = requests.get(url, timeout=10).json()
        flow = resp["flowSegmentData"]
        return {
            "location": location["name"],
            "latitude": location["lat"],
            "longitude": location["lon"],
            "vehicle_count": estimate_vehicle_count(flow),  # derive as needed
            "avg_speed_kmph": flow["currentSpeed"],
            "event_time": datetime.now(timezone.utc).isoformat(),
        }
    """
    raise NotImplementedError("Plug in your traffic API provider here.")


def run(interval_seconds=5):
    producer = get_producer()
    print(f"[traffic_producer] Publishing to topic '{Config.TOPIC_TRAFFIC}' "
          f"every {interval_seconds}s (mock_data={Config.USE_MOCK_DATA})")

    try:
        while True:
            for location in Config.LOCATIONS:
                if Config.USE_MOCK_DATA:
                    data = fetch_mock_traffic_data(location)
                else:
                    data = fetch_real_traffic_data(location)

                producer.send(Config.TOPIC_TRAFFIC, value=data)
                print(f"[traffic_producer] Sent: {data}")

            producer.flush()
            time.sleep(interval_seconds)
    except KeyboardInterrupt:
        print("[traffic_producer] Stopping...")
    finally:
        producer.close()


if __name__ == "__main__":
    run()
