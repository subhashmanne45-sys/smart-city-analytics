-- ============================================================================
-- Smart City Analytics Platform - PostgreSQL Schema
-- ============================================================================
-- Run this against your existing PostgreSQL database, e.g.:
--   psql -U postgres -d smartcity -f database/schema.sql
-- ============================================================================

CREATE TABLE IF NOT EXISTS traffic_data (
    id SERIAL PRIMARY KEY,
    location VARCHAR(100) NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    vehicle_count INTEGER NOT NULL,
    avg_speed_kmph DOUBLE PRECISION NOT NULL,
    congestion_score DOUBLE PRECISION NOT NULL,
    event_time TIMESTAMP NOT NULL,
    processed_time TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    location VARCHAR(100) NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    temperature_c DOUBLE PRECISION NOT NULL,
    humidity_pct DOUBLE PRECISION NOT NULL,
    wind_speed_kmph DOUBLE PRECISION NOT NULL,
    rainfall_mm DOUBLE PRECISION NOT NULL,
    condition VARCHAR(50),
    weather_severity_score DOUBLE PRECISION NOT NULL,
    event_time TIMESTAMP NOT NULL,
    processed_time TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pollution_data (
    id SERIAL PRIMARY KEY,
    location VARCHAR(100) NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    pm25 DOUBLE PRECISION NOT NULL,
    pm10 DOUBLE PRECISION NOT NULL,
    co_ppm DOUBLE PRECISION NOT NULL,
    no2_ppb DOUBLE PRECISION NOT NULL,
    pollution_index DOUBLE PRECISION NOT NULL,
    event_time TIMESTAMP NOT NULL,
    processed_time TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anomalies (
    id SERIAL PRIMARY KEY,
    category VARCHAR(30) NOT NULL,        -- 'traffic', 'pollution', 'weather'
    location VARCHAR(100) NOT NULL,
    metric_name VARCHAR(50) NOT NULL,
    metric_value DOUBLE PRECISION NOT NULL,
    threshold_value DOUBLE PRECISION NOT NULL,
    severity VARCHAR(20) NOT NULL,        -- 'low', 'medium', 'high', 'critical'
    description TEXT,
    detected_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ai_insights (
    id SERIAL PRIMARY KEY,
    location VARCHAR(100) NOT NULL,
    insight_text TEXT NOT NULL,
    related_anomaly_id INTEGER REFERENCES anomalies(id),
    model_used VARCHAR(50) NOT NULL,
    generated_at TIMESTAMP DEFAULT NOW()
);

-- Useful indexes for dashboard queries
CREATE INDEX IF NOT EXISTS idx_traffic_location_time ON traffic_data (location, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_weather_location_time ON weather_data (location, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_pollution_location_time ON pollution_data (location, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_anomalies_detected_at ON anomalies (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_insights_generated_at ON ai_insights (generated_at DESC);
