# BengaluruFlow — Real-Time Traffic Analytics Pipeline

A production-grade data engineering pipeline that ingests, processes, and analyzes real-time traffic data across Bangalore's major road corridors including the Outer Ring Road, Hosur Road, Whitefield, and MG Road.

## Architecture

```
TomTom Traffic API ──────────────────────────────┐
Open-Meteo Weather API ──────────────────────────┤
IoT Sensor Simulator ────────────────────────────┤
                                                  ↓
                                     Python Kafka Producers
                                                  ↓
                              Apache Kafka (3 topics)
                         bangalore-traffic-flow
                         bangalore-sensor-events
                         bangalore-weather
                                                  ↓
                         Spark Structured Streaming
                    (windowed aggregations · congestion scoring
                     anomaly detection · late-data watermarking)
                                                  ↓
                    PostgreSQL + TimescaleDB (hypertables)
                                                  ↓
                    Apache Airflow (batch orchestration)
               hourly ETL · daily archive · weekly reports
                                                  ↓
                         Grafana Live Dashboard
```

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Ingestion | Python, Apache Kafka, TomTom Traffic API, Open-Meteo API |
| Stream Processing | Apache Spark Structured Streaming (PySpark) |
| Storage | PostgreSQL 15 + TimescaleDB |
| Orchestration | Apache Airflow 2.8 |
| Visualization | Grafana |
| Infrastructure | Docker Compose |

## Services & Ports

| Service | Port | URL |
|---------|------|-----|
| Kafka broker | 29092 | localhost:29092 |
| Kafka UI | 8090 | http://localhost:8090 |
| Spark Master UI | 8080 | http://localhost:8080 |
| Spark Worker UI | 8081 | http://localhost:8081 |
| Airflow UI | 8082 | http://localhost:8082 |
| PostgreSQL | 5432 | localhost:5432 |
| Grafana | 3000 | http://localhost:3000 |

## Prerequisites

- Docker Desktop (with at least 6GB RAM allocated)
- Python 3.10+
- Git

## Quick Start

### 1. Configure environment

Copy `.env.example` to `.env` and optionally add your TomTom API key.
The pipeline runs in realistic synthetic mode without a key.

### 2. Start all services

```bash
docker compose up -d
docker compose ps
```

### 3. Start Kafka producers (3 separate terminals)

```bash
source .venv/Scripts/activate       # Windows
# source .venv/bin/activate         # Linux/Mac

python producers/traffic_producer.py   # Terminal 1
python producers/sensor_simulator.py   # Terminal 2
python producers/weather_producer.py   # Terminal 3
```

### 4. Submit Spark streaming job

```bash
bash spark/submit_job.sh
```

### 5. Access the services

| Service | URL |
|---------|-----|
| Grafana dashboard | http://localhost:3000 | 
| Airflow UI | http://localhost:8082 | 
| Kafka UI | http://localhost:8090 | 
| Spark UI | http://localhost:8080 | 

## Data Sources

**TomTom Traffic Flow API** 
- Real-time speed and congestion data per road segment
- Falls back to realistic synthetic simulation if no API key is set

**Open-Meteo API** 
- Real-time Bangalore weather every 10 minutes
- Temperature, humidity, precipitation, wind speed

**IoT Sensor Simulator**
- Simulates 30 virtual loop detectors across 10 road segments
- Time-of-day aware — higher intensity during Bangalore peak hours (8-10am, 6-9pm IST)

## Kafka Topics

| Topic | Producer | Events/min | Description |
|-------|----------|-----------|-------------|
| bangalore-traffic-flow | traffic_producer.py | 10 | Speed, jam factor per segment |
| bangalore-sensor-events | sensor_simulator.py | ~1800 | IoT sensor readings |
| bangalore-weather | weather_producer.py | 0.1 | Bangalore weather conditions |

## Road Segments Monitored

| Segment ID | Name | Corridor |
|------------|------|----------|
| BLR_ORR_001 | ORR Marathahalli to Bellandur | Outer Ring Road |
| BLR_ORR_002 | ORR Bellandur to Sarjapur | Outer Ring Road |
| BLR_ORR_003 | ORR Hebbal to Nagawara | Outer Ring Road |
| BLR_MG_001 | MG Road Trinity to Brigade | MG Road |
| BLR_EF_001 | Electronic City Flyover | EC |
| BLR_WRD_001 | Whitefield Road ITPL to WF | Whitefield |
| BLR_HSR_001 | Hosur Road Silk Board to EC | Hosur Road |
| BLR_BNR_001 | Bannerghatta Road JP Nagar | BNR |
| BLR_KGR_001 | Kanakapura Road Jayanagar | KGR |
| BLR_TML_001 | Tumkur Road Yeshwanthpur | Tumkur Road |

## Airflow DAGs

| DAG | Schedule | Description |
|-----|----------|-------------|
| hourly_etl_dag | Every hour | Corridor summaries + anomaly detection |
| daily_archive_dag | Daily 1am IST | Data quality checks + cleanup |
| weekly_report_dag | Every Monday | Worst corridors + peak hour analysis |

## Key Engineering Decisions

**TimescaleDB hypertables** — traffic_events is partitioned by week automatically. Range queries like "last 2 hours" scan only the relevant chunk instead of the full table, making them 10-100x faster as data grows.

**Spark watermarking** — 10-minute watermarks handle late-arriving sensor data. Spark waits up to 10 minutes before closing a window, so delayed IoT events are still counted in the correct window rather than dropped.

**Upsert for corridor metrics** — corridor_metrics uses INSERT ON CONFLICT DO UPDATE so Spark job restarts don't create duplicate window records. Critical for exactly-once semantics in streaming pipelines.

**Synthetic fallback** — traffic_producer.py runs in realistic synthetic mode when no TomTom API key is set. The model is time-of-day aware with Bangalore-specific rush hour patterns and per-corridor congestion biases.

**Single docker compose up** — all 9 services (Zookeeper, Kafka, Kafka UI, PostgreSQL, Spark Master, Spark Worker, Airflow, Grafana) start with health checks and proper dependency ordering.

## Teardown

```bash
docker compose down        # stop containers, keep data
docker compose down -v     # stop containers AND delete all data
```

## Project Structure

```
bengaluruflow/
├── docker-compose.yml
├── .env.example
├── requirements.txt
├── README.md
├── producers/
│   ├── traffic_producer.py      # TomTom API + synthetic fallback
│   ├── weather_producer.py      # Open-Meteo real weather
│   └── sensor_simulator.py      # IoT sensor simulation
├── spark/
│   ├── streaming_job.py         # Spark Structured Streaming job
│   └── submit_job.sh            # spark-submit helper script
├── airflow/
│   └── dags/
│       ├── hourly_etl_dag.py    # hourly corridor ETL
│       ├── daily_archive_dag.py # daily archive + DQ checks
│       └── weekly_report_dag.py # weekly performance report
├── postgres/
│   └── init/
│       └── 01_init.sql          # schema + TimescaleDB setup
└── grafana/
    └── provisioning/
        ├── datasources/
        │   └── postgres.yml
        └── dashboards/
            ├── dashboard.yml
            └── traffic_dashboard.json
```

## Author

Built by Sneha Prakash — data engineering portfolio project.