# 🏙️ AI-Powered Real-Time Smart City Analytics Platform

A real-time analytics platform that ingests live traffic, weather, and
air-quality data, processes it through a streaming pipeline (Kafka + Spark
Structured Streaming), stores results in PostgreSQL, generates predictive
insights using a locally hosted LLM (Qwen2.5 via Ollama), and visualizes
everything on an interactive Streamlit dashboard.

## Architecture

```
Traffic API ──┐
Weather API ──┼──► Apache Kafka ──► Spark Streaming ──► PostgreSQL
Pollution API─┘                                              │
                                                              ▼
                                            AI Analytics Agent (Ollama + Qwen2.5)
                                                              │
                                                              ▼
                                                  Streamlit Dashboard
```

## Project Structure

```
smart-city-analytics/
├── docker-compose.yml        # Kafka, Zookeeper, Kafka UI, Ollama
├── requirements.txt
├── .env.example
├── data_ingestion/
│   ├── config.py             # Shared configuration
│   ├── traffic_producer.py   # Publishes traffic events to Kafka
│   ├── weather_producer.py   # Publishes weather events to Kafka
│   └── pollution_producer.py # Publishes pollution events to Kafka
├── spark_streaming/
│   └── stream_processor.py   # Consumes Kafka, computes scores, writes to Postgres
├── database/
│   └── schema.sql             # PostgreSQL schema
├── ai_agent/
│   └── insights_agent.py     # Queries Postgres, calls Ollama, stores insights
└── dashboard/
    └── app.py                 # Streamlit dashboard
```

## Prerequisites

- Docker Desktop (for Kafka + Ollama)
- PostgreSQL running locally (you already have this)
- Python 3.10+
- Java 8/11/17 (required by PySpark)

## Setup

### 1. Clone & install Python dependencies

```bash
cd smart-city-analytics
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Configure environment

```bash
cp .env.example .env
```

Edit `.env` and set your PostgreSQL credentials (host/port/db/user/password
for your existing local instance). Leave `USE_MOCK_DATA=true` to run without
real API keys.

### 3. Start Kafka + Ollama

```bash
docker compose up -d
```

Pull the Qwen2.5 model into Ollama (one-time):

```bash
docker exec -it smartcity-ollama ollama pull qwen2.5
```

Kafka UI is available at http://localhost:8085 to inspect topics.

### 4. Create the database schema

```bash
psql -U postgres -d smartcity -f database/schema.sql
```

(Create the `smartcity` database first if it doesn't exist:
`createdb -U postgres smartcity`)

### 5. Start the data producers

In separate terminals:

```bash
python data_ingestion/traffic_producer.py
python data_ingestion/weather_producer.py
python data_ingestion/pollution_producer.py
```

### 6. Start the Spark Streaming processor

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
  spark_streaming/stream_processor.py
```

> The `--packages` flags download the Kafka connector and PostgreSQL JDBC
> driver on first run (requires internet access).

### 7. Start the AI analytics agent

```bash
python ai_agent/insights_agent.py
```

### 8. Launch the dashboard

```bash
streamlit run dashboard/app.py
```

Open http://localhost:8501 to view live traffic, pollution, and weather
metrics, AI-generated recommendations, and anomaly alerts.

## How It Works

1. **Producers** generate (mock or real) traffic, weather, and pollution
   events every few seconds and publish them as JSON to Kafka topics.
2. **Spark Streaming** consumes each topic, computes derived metrics:
   - `congestion_score` (0–100) from vehicle count + average speed
   - `weather_severity_score` (0–100) from rainfall + wind speed
   - `pollution_index` from PM2.5, PM10, and NO2
   It writes enriched records to PostgreSQL and flags anomalies that
   exceed configured thresholds.
3. **AI Analytics Agent** periodically reads the latest metrics and
   anomalies per location, builds a prompt, and asks Qwen2.5 (via Ollama)
   for a short predictive insight, which is stored in `ai_insights`.
4. **Streamlit Dashboard** queries PostgreSQL directly and renders live
   metrics, trend charts, AI recommendations, and anomaly alerts —
   auto-refreshable for a real-time feel.

## Switching to Real APIs

Set `USE_MOCK_DATA=false` in `.env` and provide API keys:

| Data | Suggested Provider |
|---|---|
| Weather | [OpenWeatherMap](https://openweathermap.org/api) |
| Pollution | [WAQI](https://aqicn.org/api/) |
| Traffic | [TomTom Traffic API](https://developer.tomtom.com/traffic-api) or Google Maps Roads API |

For traffic, implement `fetch_real_traffic_data()` in
`data_ingestion/traffic_producer.py` for your chosen provider, since
traffic APIs vary significantly in response format.

## Anomaly Thresholds

Configured in `spark_streaming/stream_processor.py`:

```python
THRESHOLDS = {
    "congestion_score": 80.0,
    "pollution_index": 200.0,
    "weather_severity_score": 70.0,
}
```

Adjust these to tune sensitivity. Anomalies are classified as `medium`,
`high`, or `critical` based on how far they exceed the threshold.

## Technology Stack

| Layer | Technology |
|---|---|
| Language | Python |
| Streaming | Apache Kafka |
| Processing | Apache Spark Structured Streaming |
| Database | PostgreSQL |
| AI/LLM | Ollama (Qwen2.5) |
| Dashboard | Streamlit + Plotly |
| Containerization | Docker / Docker Compose |

## Troubleshooting

- **Spark can't connect to Kafka**: ensure `docker compose up -d` succeeded
  and Kafka is reachable at `localhost:9092`.
- **JDBC write fails**: verify `.env` PostgreSQL credentials and that the
  `smartcity` database + schema exist.
- **Ollama errors**: confirm `docker exec -it smartcity-ollama ollama pull qwen2.5`
  completed and the container is running (`docker ps`).
- **Dashboard shows no data**: check that producers, Spark, and the AI agent
  are all running — data flows through the full pipeline before appearing.
