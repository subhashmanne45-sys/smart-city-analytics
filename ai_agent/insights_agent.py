"""
AI Analytics Agent
--------------------
Periodically queries PostgreSQL for the latest traffic, weather, and
pollution metrics plus any unresolved anomalies, sends a summarized
prompt to a local Qwen2.5 model via Ollama, and stores the generated
natural-language insight back into the `ai_insights` table.
"""

import os
import sys
import time

import psycopg2
import psycopg2.extras
import requests

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "data_ingestion"))
from config import Config  # noqa: E402


def get_connection():
    return psycopg2.connect(Config.postgres_dsn())


def fetch_latest_metrics(conn, location):
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT vehicle_count, avg_speed_kmph, congestion_score, event_time
            FROM traffic_data
            WHERE location = %s
            ORDER BY event_time DESC LIMIT 1
            """,
            (location,),
        )
        traffic = cur.fetchone()

        cur.execute(
            """
            SELECT temperature_c, humidity_pct, wind_speed_kmph, rainfall_mm,
                   condition, weather_severity_score, event_time
            FROM weather_data
            WHERE location = %s
            ORDER BY event_time DESC LIMIT 1
            """,
            (location,),
        )
        weather = cur.fetchone()

        cur.execute(
            """
            SELECT pm25, pm10, co_ppm, no2_ppb, pollution_index, event_time
            FROM pollution_data
            WHERE location = %s
            ORDER BY event_time DESC LIMIT 1
            """,
            (location,),
        )
        pollution = cur.fetchone()

    return traffic, weather, pollution


def fetch_recent_anomalies(conn, location, limit=5):
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT id, category, metric_name, metric_value, threshold_value,
                   severity, description, detected_at
            FROM anomalies
            WHERE location = %s
            ORDER BY detected_at DESC LIMIT %s
            """,
            (location, limit),
        )
        return cur.fetchall()


def build_prompt(location, traffic, weather, pollution, anomalies):
    lines = [
        f"You are a smart city analytics assistant. Analyze the current "
        f"conditions for {location} and provide a short, actionable insight "
        f"(2-3 sentences) predicting near-term conditions (next 15-30 minutes) "
        f"and any recommended actions for city traffic/environment management.",
        "",
        "Current data:",
    ]

    if traffic:
        lines.append(
            f"- Traffic: {traffic['vehicle_count']} vehicles, "
            f"avg speed {traffic['avg_speed_kmph']} km/h, "
            f"congestion score {traffic['congestion_score']:.1f}/100"
        )
    if weather:
        lines.append(
            f"- Weather: {weather['condition']}, {weather['temperature_c']}C, "
            f"humidity {weather['humidity_pct']}%, "
            f"wind {weather['wind_speed_kmph']} km/h, "
            f"rainfall {weather['rainfall_mm']} mm, "
            f"severity score {weather['weather_severity_score']:.1f}/100"
        )
    if pollution:
        lines.append(
            f"- Air quality: PM2.5 {pollution['pm25']}, PM10 {pollution['pm10']}, "
            f"NO2 {pollution['no2_ppb']} ppb, pollution index {pollution['pollution_index']:.1f}"
        )

    if anomalies:
        lines.append("")
        lines.append("Recent anomalies:")
        for a in anomalies:
            lines.append(
                f"- [{a['severity'].upper()}] {a['category']} anomaly: "
                f"{a['metric_name']}={a['metric_value']:.2f} "
                f"(threshold {a['threshold_value']})"
            )

    lines.append("")
    lines.append("Respond with only the insight text, no preamble.")

    return "\n".join(lines)


def query_ollama(prompt):
    url = f"{Config.OLLAMA_HOST}/api/generate"
    payload = {
        "model": Config.OLLAMA_MODEL,
        "prompt": prompt,
        "stream": False,
    }
    resp = requests.post(url, json=payload, timeout=120)
    resp.raise_for_status()
    return resp.json().get("response", "").strip()


def save_insight(conn, location, insight_text, related_anomaly_id=None):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ai_insights (location, insight_text, related_anomaly_id, model_used)
            VALUES (%s, %s, %s, %s)
            """,
            (location, insight_text, related_anomaly_id, Config.OLLAMA_MODEL),
        )
    conn.commit()


def run(interval_seconds=60):
    print(f"[insights_agent] Starting AI analytics agent "
          f"(model={Config.OLLAMA_MODEL}, every {interval_seconds}s)")

    while True:
        try:
            conn = get_connection()
            try:
                for location in Config.LOCATIONS:
                    name = location["name"]
                    try:
                        traffic, weather, pollution = fetch_latest_metrics(conn, name)
                    except Exception as e:
                        print(f"[insights_agent] DB error for {name}: {e}")
                        try:
                            conn.close()
                        except Exception:
                            pass
                        conn = get_connection()
                        continue

                    if not (traffic or weather or pollution):
                        continue

                    anomalies = fetch_recent_anomalies(conn, name)
                    prompt = build_prompt(name, traffic, weather, pollution, anomalies)

                    try:
                        insight = query_ollama(prompt)
                    except Exception as e:
                        print(f"[insights_agent] Ollama error for {name}: {e}")
                        continue

                    related_anomaly_id = anomalies[0]["id"] if anomalies else None
                    save_insight(conn, name, insight, related_anomaly_id)
                    print(f"[insights_agent] {name}: {insight}")
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
        except Exception as e:
            print(f"[insights_agent] Connection error: {e}")

        time.sleep(interval_seconds)


if __name__ == "__main__":
    run()
