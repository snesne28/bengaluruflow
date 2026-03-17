#!/bin/bash
echo "Submitting Bangalore Traffic Streaming Job to Spark..."

MSYS_NO_PATHCONV=1 docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.streaming.stopGracefullyOnShutdown=true \
  --conf "spark.executorEnv.KAFKA_BROKER=kafka:9092" \
  --conf "spark.executorEnv.POSTGRES_USER=traffic_user" \
  --conf "spark.executorEnv.POSTGRES_PASSWORD=traffic_pass" \
  --conf "spark.executorEnv.SPARK_MASTER=spark://spark-master:7077" \
  --conf "spark.executorEnv.PYTHONPATH=/opt/spark/python" \
  --driver-memory 1500m \
  --executor-memory 1500m \
  /opt/spark-apps/streaming_job.py