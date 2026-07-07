"""
Shared configuration loader for the Smart City Analytics Platform.
Loads settings from a .env file (see .env.example) using python-dotenv.
"""

import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    # Kafka
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    TOPIC_TRAFFIC = os.getenv("TOPIC_TRAFFIC", "traffic-data")
    TOPIC_WEATHER = os.getenv("TOPIC_WEATHER", "weather-data")
    TOPIC_POLLUTION = os.getenv("TOPIC_POLLUTION", "pollution-data")

    # PostgreSQL
    POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
    POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
    POSTGRES_DB = os.getenv("POSTGRES_DB", "smartcity")
    POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
    POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

    @classmethod
    def postgres_dsn(cls):
        return (
            f"host={cls.POSTGRES_HOST} port={cls.POSTGRES_PORT} "
            f"dbname={cls.POSTGRES_DB} user={cls.POSTGRES_USER} "
            f"password={cls.POSTGRES_PASSWORD}"
        )

    @classmethod
    def sqlalchemy_url(cls):
        return (
            f"postgresql+psycopg2://{cls.POSTGRES_USER}:{cls.POSTGRES_PASSWORD}"
            f"@{cls.POSTGRES_HOST}:{cls.POSTGRES_PORT}/{cls.POSTGRES_DB}"
        )

    # Ollama
    OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://localhost:11434")
    OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "qwen2.5")

    # External APIs
    WEATHER_API_KEY = os.getenv("WEATHER_API_KEY", "")
    WEATHER_API_CITY = os.getenv("WEATHER_API_CITY", "Hyderabad")
    TRAFFIC_API_KEY = os.getenv("TRAFFIC_API_KEY", "")
    POLLUTION_API_KEY = os.getenv("POLLUTION_API_KEY", "")

    USE_MOCK_DATA = os.getenv("USE_MOCK_DATA", "true").lower() == "true"

    # City locations used by producers/dashboard (lat/lon for Hyderabad zones)
    LOCATIONS = [
        {"name": "Hyderabad IT Corridor", "lat": 17.4435, "lon": 78.3772},
        {"name": "Hitech City", "lat": 17.4483, "lon": 78.3915},
        {"name": "Secunderabad", "lat": 17.4399, "lon": 78.4983},
        {"name": "Banjara Hills", "lat": 17.4156, "lon": 78.4347},
        {"name": "Kukatpally", "lat": 17.4849, "lon": 78.4138},
    ]
