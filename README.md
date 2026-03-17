# Bangalore Real-Time Traffic Analytics Pipeline

A production-grade data engineering project using Python, Apache Kafka,
Apache Spark, Apache Airflow, PostgreSQL (TimescaleDB), and AWS.

## Architecture

```
IoT Sensors / HERE API / Weather API
        ↓
   Python Producers
        ↓
   Apache Kafka (3 topics)
        ↓
Spark Structured Streaming
        ↓
PostgreSQL (TimescaleDB)  +  AWS S3
        ↓
   Apache Airflow (batch ETL + orchestration)
        ↓
  AWS Redshift + QuickSight
```

## Services & Ports

| Service          | Port  | URL                          |
|-----------------|-------|------------------------------|
| Kafka broker     | 9092  | localhost:9092               |
| Kafka UI         | 8090  | http://localhost:8090        |
| Spark Master UI  | 8080  | http://localhost:8080        |
| Spark Worker UI  | 8081  | http://localhost:8081        |
| Airflow UI       | 8082  | http://localhost:8082        |
| PostgreSQL       | 5432  | localhost:5432               |

## Prerequisites

- Docker Desktop with WSL2 backend (at least 8GB RAM allocated)
- Docker Compose v2
- WSL2 (Ubuntu 20.04+)

## Setup

### 1. Clone and configure

```bash
git clone <repo>
cd bangalore-traffic-pipeline
cp .env .env.local   # edit with your HERE API key
```

### 2. Set your HERE API key

Get a free key at https://developer.here.com (250k requests/month free).
Edit `.env` and replace `your_here_api_key_here` with your actual key.

### 3. Start all services

```bash
docker compose up -d
```

### 4. Check all services are healthy

```bash
docker compose ps
```

All services should show `healthy` or `running`.

### 5. Verify Kafka topics are created

```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### 6. Verify PostgreSQL schema

```bash
docker exec -it postgres psql -U traffic_user -d traffic_db -c "\dt"
```

## Running the Pipeline

### Start Kafka producers (Phase 2)

```bash
cd producers
pip install -r ../requirements.txt
python traffic_producer.py      # HERE API + synthetic sensors
python weather_producer.py      # Open-Meteo weather data
```

### Submit Spark streaming job (Phase 3)

```bash
docker exec spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark-apps/streaming_job.py
```

### Access Airflow (Phase 5)

Open http://localhost:8082
- Username: admin
- Password: admin

## Teardown

```bash
docker compose down          # stop containers, keep volumes
docker compose down -v       # stop containers AND delete all data
```

## Project Structure

```
bangalore-traffic-pipeline/
├── docker-compose.yml
├── .env
├── requirements.txt
├── README.md
├── producers/
│   ├── traffic_producer.py      # Phase 2
│   ├── weather_producer.py      # Phase 2
│   └── sensor_simulator.py      # Phase 2
├── spark/
│   ├── streaming_job.py         # Phase 3
│   └── batch_job.py             # Phase 3
├── airflow/
│   └── dags/
│       ├── hourly_etl_dag.py    # Phase 5
│       ├── daily_archive_dag.py # Phase 5
│       └── weekly_redshift_dag.py # Phase 5
├── postgres/
│   └── init/
│       └── 01_init.sql          # Phase 1 (auto-runs on first start)
└── aws/
    └── terraform/               # Phase 6
```