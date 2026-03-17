"""
streaming_job.py
-----------------
Spark Structured Streaming job that:
  1. Reads from 3 Kafka topics simultaneously
  2. Computes 5-minute tumbling windows per road segment
  3. Scores congestion level
  4. Detects anomalies (sudden speed drops)
  5. Joins weather data for correlation
  6. Writes results to PostgreSQL (traffic_events, corridor_metrics, incidents)

Run with:
  spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 \
    spark/streaming_job.py
"""

import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType,
    BooleanType, TimestampType
)
# Config — values passed via --conf in spark-submit
KAFKA_BROKER  = os.getenv("KAFKA_BROKER", "kafka:9092")
PG_URL        = "jdbc:postgresql://postgres:5432/traffic_db"
PG_PROPERTIES = {
    "user":     os.getenv("POSTGRES_USER", "traffic_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "traffic_pass"),
    "driver":   "org.postgresql.Driver"
}

TRAFFIC_TOPIC = "bangalore-traffic-flow"
SENSOR_TOPIC  = "bangalore-sensor-events"
WEATHER_TOPIC = "bangalore-weather"

# ─────────────────────────────────────────
# Schemas — tell Spark what JSON looks like
# ─────────────────────────────────────────
TRAFFIC_SCHEMA = StructType([
    StructField("event_time",       StringType(),  True),
    StructField("segment_id",       StringType(),  True),
    StructField("segment_name",     StringType(),  True),
    StructField("corridor",         StringType(),  True),
    StructField("current_speed",    DoubleType(),  True),
    StructField("free_flow_speed",  DoubleType(),  True),
    StructField("jam_factor",       DoubleType(),  True),
    StructField("vehicle_count",    IntegerType(), True),
    StructField("congestion_level", StringType(),  True),
    StructField("lat",              DoubleType(),  True),
    StructField("lon",              DoubleType(),  True),
    StructField("source",           StringType(),  True),
])

SENSOR_SCHEMA = StructType([
    StructField("event_time",       StringType(),  True),
    StructField("sensor_id",        StringType(),  True),
    StructField("segment_id",       StringType(),  True),
    StructField("segment_name",     StringType(),  True),
    StructField("corridor",         StringType(),  True),
    StructField("lane",             IntegerType(), True),
    StructField("vehicle_detected", BooleanType(), True),
    StructField("speed_kmh",        DoubleType(),  True),
    StructField("vehicle_class",    StringType(),  True),
    StructField("occupancy",        DoubleType(),  True),
    StructField("intensity_factor", DoubleType(),  True),
    StructField("source",           StringType(),  True),
])

WEATHER_SCHEMA = StructType([
    StructField("event_time",        StringType(),  True),
    StructField("temperature_c",     DoubleType(),  True),
    StructField("humidity_pct",      DoubleType(),  True),
    StructField("precipitation_mm",  DoubleType(),  True),
    StructField("wind_speed_kmh",    DoubleType(),  True),
    StructField("weather_code",      IntegerType(), True),
    StructField("weather_desc",      StringType(),  True),
    StructField("is_raining",        BooleanType(), True),
    StructField("source",            StringType(),  True),
])

# ─────────────────────────────────────────
# Spark session
# ─────────────────────────────────────────
def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("BangaloreTrafficStreaming")
        .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoints")
        # Allow late data up to 10 minutes
        .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false")
        .getOrCreate()
    )

# ─────────────────────────────────────────
# Read from Kafka
# ─────────────────────────────────────────
def read_kafka_topic(spark: SparkSession, topic: str, schema: StructType):
    """Read a Kafka topic as a streaming DataFrame and parse JSON."""
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Kafka gives us bytes — parse the value as JSON
    parsed = (
        raw
        .select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )
    return parsed

# ─────────────────────────────────────────
# Congestion scoring UDF
# ─────────────────────────────────────────
@F.udf(StringType())
def score_congestion(jam_factor: float) -> str:
    if jam_factor is None:
        return "UNKNOWN"
    if jam_factor < 2.0:
        return "FREE"
    elif jam_factor < 4.0:
        return "SLOW"
    elif jam_factor < 7.0:
        return "HEAVY"
    else:
        return "BLOCKED"

# ─────────────────────────────────────────
# Stream 1: Traffic events → PostgreSQL
# Write raw enriched events to traffic_events table
# ─────────────────────────────────────────
def write_traffic_events(traffic_df, weather_df):
    """
    Join latest weather with each traffic event and write to PostgreSQL.
    Uses foreachBatch to do a JDBC write per micro-batch.
    """

    def process_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        enriched = (
            batch_df
            .withColumn("congestion_level", score_congestion(F.col("jam_factor")))
            #.withColumn("raw_payload", F.to_json(F.struct("*")))
            .select(
                F.col("event_time"),
                F.col("segment_id"),
                F.col("current_speed"),
                F.col("free_flow_speed"),
                F.col("jam_factor"),
                F.col("vehicle_count"),
                F.col("congestion_level"),
                F.col("source")
                #F.col("raw_payload"),
            )
        )

        enriched.write.jdbc(
            url=PG_URL,
            table="traffic_events",
            mode="append",
            properties=PG_PROPERTIES
        )
        print(f"[Batch {batch_id}] Wrote {enriched.count()} traffic events to PostgreSQL")

    return (
        traffic_df
        .writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoints/traffic-events")
        .trigger(processingTime="30 seconds")
        .start()
    )

# ─────────────────────────────────────────
# Stream 2: 5-minute windowed aggregations
# Compute per-corridor metrics and write to corridor_metrics
# ─────────────────────────────────────────
def write_corridor_metrics(traffic_df):
    """
    Tumbling 5-minute windows per corridor.
    Watermark of 10 minutes handles late-arriving data.
    """

    windowed = (
        traffic_df
        .withWatermark("event_time", "10 minutes")
        .groupBy(
            F.window("event_time", "5 minutes").alias("window"),
            F.col("corridor")
        )
        .agg(
            F.avg("current_speed").alias("avg_speed"),
            F.avg("jam_factor").alias("avg_jam_factor"),
            F.sum("vehicle_count").alias("total_vehicles"),
            F.count(F.when(F.col("jam_factor") >= 4.0, 1)).alias("congested_segments"),
            F.count("*").alias("total_segments"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("corridor"),
            F.round("avg_speed", 2).alias("avg_speed"),
            F.round("avg_jam_factor", 2).alias("avg_jam_factor"),
            F.col("total_vehicles").cast(IntegerType()),
            F.col("congested_segments").cast(IntegerType()),
            F.col("total_segments").cast(IntegerType()),
        )
    )

def write_metrics_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    import psycopg2

    rows = batch_df.collect()
    conn = psycopg2.connect(
        host="postgres", port=5432,
        dbname="traffic_db",
        user="traffic_user",
        password="traffic_pass"
    )
    cur = conn.cursor()
    for row in rows:
        cur.execute("""
            INSERT INTO corridor_metrics
                (window_start, window_end, corridor, avg_speed, avg_jam_factor,
                 total_vehicles, congested_segments, total_segments)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (window_start, corridor)
            DO UPDATE SET
                avg_speed          = EXCLUDED.avg_speed,
                avg_jam_factor     = EXCLUDED.avg_jam_factor,
                total_vehicles     = EXCLUDED.total_vehicles,
                congested_segments = EXCLUDED.congested_segments,
                total_segments     = EXCLUDED.total_segments
        """, (
            row.window_start, row.window_end, row.corridor,
            float(row.avg_speed) if row.avg_speed else None,
            float(row.avg_jam_factor) if row.avg_jam_factor else None,
            int(row.total_vehicles) if row.total_vehicles else 0,
            int(row.congested_segments) if row.congested_segments else 0,
            int(row.total_segments) if row.total_segments else 0,
        ))
    conn.commit()
    cur.close()
    conn.close()
    print(f"[Batch {batch_id}] Upserted {len(rows)} corridor metric windows")
# ─────────────────────────────────────────
# Stream 3: Anomaly detection
# Detect sudden speed drops → write to incidents table
# ─────────────────────────────────────────
def write_anomalies(traffic_df):
    """
    Flag events where:
    - jam_factor > 8.0  (near total blockage), OR
    - current_speed < 5 km/h (basically stopped)
    These are written to the incidents table.
    """

    anomalies = (
        traffic_df
        .filter(
            (F.col("jam_factor") >= 8.0) |
            (F.col("current_speed") <= 5.0)
        )
        .select(
            F.col("event_time").alias("detected_at"),
            F.col("segment_id"),
            F.lit("ANOMALY").alias("incident_type"),
            F.when(F.col("jam_factor") >= 9.0, "HIGH")
             .when(F.col("jam_factor") >= 8.0, "MEDIUM")
             .otherwise("LOW").alias("severity"),
            F.concat_ws(" ",
                F.lit("Severe congestion on"),
                F.col("segment_id"),
                F.lit("— speed:"),
                F.col("current_speed").cast(StringType()),
                F.lit("km/h, jam factor:"),
                F.col("jam_factor").cast(StringType())
            ).alias("description"),
        )
    )

    def write_anomaly_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        batch_df.write.jdbc(
            url=PG_URL,
            table="incidents",
            mode="append",
            properties=PG_PROPERTIES
        )
        count = batch_df.count()
        if count > 0:
            print(f"[Batch {batch_id}] ALERT: {count} anomalies detected and logged!")

    return (
        anomalies
        .writeStream
        .foreachBatch(write_anomaly_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoints/anomalies")
        .trigger(processingTime="30 seconds")
        .start()
    )

# ─────────────────────────────────────────
# Stream 4: Console monitor (dev only)
# Prints live traffic summary to terminal
# ─────────────────────────────────────────
def write_console_monitor(traffic_df):
    """Print a live summary to console — useful during development."""
    summary = (
        traffic_df
        .select(
            "event_time", "segment_id", "corridor",
            "current_speed", "jam_factor", "congestion_level"
        )
    )
    return (
        summary
        .writeStream
        .format("console")
        .option("truncate", "false")
        .option("numRows", "10")
        .trigger(processingTime="60 seconds")
        .start()
    )

# ─────────────────────────────────────────
# Main
# ─────────────────────────────────────────
def main():
    print("=" * 60)
    print("Bangalore Traffic Streaming Job starting...")
    print(f"Kafka broker : {KAFKA_BROKER}")
    print(f"PostgreSQL   : {PG_URL}")
    print("=" * 60)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Read all 3 topics
    traffic_df = read_kafka_topic(spark, TRAFFIC_TOPIC, TRAFFIC_SCHEMA)
    sensor_df  = read_kafka_topic(spark, SENSOR_TOPIC,  SENSOR_SCHEMA)
    weather_df = read_kafka_topic(spark, WEATHER_TOPIC, WEATHER_SCHEMA)

    # Start all 4 streaming queries in parallel
    q1 = write_traffic_events(traffic_df, weather_df)
    q2 = write_corridor_metrics(traffic_df)
    q3 = write_anomalies(traffic_df)
    q4 = write_console_monitor(traffic_df)

    print("All streaming queries started. Waiting for data...")
    print("Press Ctrl+C to stop.")

    # Wait for all queries — runs forever until interrupted
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()