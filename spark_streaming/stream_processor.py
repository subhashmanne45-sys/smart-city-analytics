"""
Spark Structured Streaming Processor
---------------------------------------
Consumes traffic, weather, and pollution events from Kafka, computes
derived metrics (congestion score, weather severity score, pollution
index), writes results to PostgreSQL, and runs anomaly detection.

Run with:
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
        spark_streaming/stream_processor.py

(The --packages flags pull the Kafka connector and PostgreSQL JDBC driver.)
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, current_timestamp, lit, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

# Allow importing Config from data_ingestion/
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "data_ingestion"))
from config import Config  # noqa: E402


JDBC_URL = (
    f"jdbc:postgresql://{Config.POSTGRES_HOST}:{Config.POSTGRES_PORT}/{Config.POSTGRES_DB}"
)
JDBC_PROPERTIES = {
    "user": Config.POSTGRES_USER,
    "password": Config.POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
}

# ---------------------------------------------------------------------------
# Schemas for incoming Kafka JSON payloads
# ---------------------------------------------------------------------------
traffic_schema = StructType([
    StructField("location", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("vehicle_count", IntegerType()),
    StructField("avg_speed_kmph", DoubleType()),
    StructField("event_time", StringType()),
])

weather_schema = StructType([
    StructField("location", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("temperature_c", DoubleType()),
    StructField("humidity_pct", DoubleType()),
    StructField("wind_speed_kmph", DoubleType()),
    StructField("rainfall_mm", DoubleType()),
    StructField("condition", StringType()),
    StructField("event_time", StringType()),
])

pollution_schema = StructType([
    StructField("location", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("pm25", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("co_ppm", DoubleType()),
    StructField("no2_ppb", DoubleType()),
    StructField("event_time", StringType()),
])

# ---------------------------------------------------------------------------
# Anomaly thresholds
# ---------------------------------------------------------------------------
THRESHOLDS = {
    "congestion_score": 80.0,    # 0-100 scale
    "pollution_index": 200.0,    # roughly AQI scale
    "weather_severity_score": 70.0,  # 0-100 scale
}


def read_kafka_stream(spark, topic, schema):
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", Config.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )
    return (
        raw.select(from_json(col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", col("event_time").cast("timestamp"))
    )


def write_traffic_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Congestion score: weighted combination of vehicle density and inverse speed
    enriched = batch_df.withColumn(
        "congestion_score",
        (
            (col("vehicle_count") / 10.0) * 0.6
            + ((80.0 - col("avg_speed_kmph")) / 80.0 * 100) * 0.4
        ).cast("double"),
    ).withColumn("processed_time", current_timestamp())

    enriched = enriched.withColumn(
        "congestion_score",
        when(col("congestion_score") < 0, lit(0.0))
        .when(col("congestion_score") > 100, lit(100.0))
        .otherwise(col("congestion_score")),
    )

    (
        enriched.select(
            "location", "latitude", "longitude", "vehicle_count",
            "avg_speed_kmph", "congestion_score", "event_time", "processed_time"
        )
        .write.jdbc(url=JDBC_URL, table="traffic_data", mode="append", properties=JDBC_PROPERTIES)
    )

    detect_anomalies(enriched, "traffic", "congestion_score")


def write_weather_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Weather severity: combination of rainfall and wind speed
    enriched = batch_df.withColumn(
        "weather_severity_score",
        (
            (col("rainfall_mm") / 80.0 * 100) * 0.6
            + (col("wind_speed_kmph") / 60.0 * 100) * 0.4
        ).cast("double"),
    ).withColumn("processed_time", current_timestamp())

    enriched = enriched.withColumn(
        "weather_severity_score",
        when(col("weather_severity_score") > 100, lit(100.0))
        .otherwise(col("weather_severity_score")),
    )

    (
        enriched.select(
            "location", "latitude", "longitude", "temperature_c", "humidity_pct",
            "wind_speed_kmph", "rainfall_mm", "condition", "weather_severity_score",
            "event_time", "processed_time"
        )
        .write.jdbc(url=JDBC_URL, table="weather_data", mode="append", properties=JDBC_PROPERTIES)
    )

    detect_anomalies(enriched, "weather", "weather_severity_score")


def write_pollution_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Pollution index: weighted combination of PM2.5, PM10, NO2 (simplified AQI proxy)
    enriched = batch_df.withColumn(
        "pollution_index",
        (
            col("pm25") * 2.0
            + col("pm10") * 1.0
            + col("no2_ppb") * 0.5
        ).cast("double"),
    ).withColumn("processed_time", current_timestamp())

    (
        enriched.select(
            "location", "latitude", "longitude", "pm25", "pm10", "co_ppm",
            "no2_ppb", "pollution_index", "event_time", "processed_time"
        )
        .write.jdbc(url=JDBC_URL, table="pollution_data", mode="append", properties=JDBC_PROPERTIES)
    )

    detect_anomalies(enriched, "pollution", "pollution_index")


def detect_anomalies(enriched_df, category, metric_col):
    """Flag rows exceeding the threshold for the given metric and write to anomalies table."""
    threshold = THRESHOLDS[metric_col]

    flagged = enriched_df.filter(col(metric_col) > threshold)
    if flagged.isEmpty():
        return

    severity_expr = (
        when(col(metric_col) > threshold * 1.5, lit("critical"))
        .when(col(metric_col) > threshold * 1.2, lit("high"))
        .otherwise(lit("medium"))
    )

    anomalies = (
        flagged
        .withColumn("category", lit(category))
        .withColumn("metric_name", lit(metric_col))
        .withColumn("metric_value", col(metric_col))
        .withColumn("threshold_value", lit(threshold))
        .withColumn("severity", severity_expr)
        .withColumn(
            "description",
            (lit(f"{category} anomaly detected: ") + col(metric_col).cast("string")
             + lit(f" exceeds threshold {threshold}"))
        )
        .select(
            "category", "location", "metric_name", "metric_value",
            "threshold_value", "severity", "description"
        )
    )

    anomalies.write.jdbc(
        url=JDBC_URL, table="anomalies", mode="append", properties=JDBC_PROPERTIES
    )

    for row in anomalies.collect():
        print(f"[ANOMALY] {row['category'].upper()} | {row['location']} | "
              f"{row['metric_name']}={row['metric_value']:.2f} "
              f"(threshold={row['threshold_value']}) severity={row['severity']}")


def main():
    spark = (
        SparkSession.builder
        .appName("SmartCityStreamProcessor")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    traffic_df = read_kafka_stream(spark, Config.TOPIC_TRAFFIC, traffic_schema)
    weather_df = read_kafka_stream(spark, Config.TOPIC_WEATHER, weather_schema)
    pollution_df = read_kafka_stream(spark, Config.TOPIC_POLLUTION, pollution_schema)

    import tempfile
    checkpoint_base = os.path.join(tempfile.gettempdir(), "spark_checkpoints")

    traffic_query = (
        traffic_df.writeStream
        .foreachBatch(write_traffic_batch)
        .option("checkpointLocation", os.path.join(checkpoint_base, "traffic"))
        .start()
    )

    weather_query = (
        weather_df.writeStream
        .foreachBatch(write_weather_batch)
        .option("checkpointLocation", os.path.join(checkpoint_base, "weather"))
        .start()
    )

    pollution_query = (
        pollution_df.writeStream
        .foreachBatch(write_pollution_batch)
        .option("checkpointLocation", os.path.join(checkpoint_base, "pollution"))
        .start()
    )

    print("[stream_processor] Streaming queries started. Awaiting data...")

    traffic_query.awaitTermination()
    weather_query.awaitTermination()
    pollution_query.awaitTermination()


if __name__ == "__main__":
    main()
