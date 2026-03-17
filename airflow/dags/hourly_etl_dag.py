"""
hourly_etl_dag.py
------------------
Runs every hour. Computes corridor-level performance summaries
from the last hour of traffic_events and updates corridor_metrics.
Also flags any unresolved incidents older than 30 minutes.

Schedule: Every hour at minute 0
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
import psycopg2
import logging

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────
# Default args
# ─────────────────────────────────────────
default_args = {
    "owner":            "traffic-pipeline",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

# ─────────────────────────────────────────
# DB connection helper
# ─────────────────────────────────────────
def get_conn():
    return psycopg2.connect(
        host="postgres",
        port=5432,
        dbname="traffic_db",
        user="traffic_user",
        password="traffic_pass"
    )

# ─────────────────────────────────────────
# Task 1: Check data freshness
# Fails if no data received in last 2 hours
# ─────────────────────────────────────────
def check_data_freshness(**context):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
        SELECT COUNT(*), MAX(event_time)
        FROM traffic_events
        WHERE event_time > NOW() - INTERVAL '2 hours'
    """)
    count, last_event = cur.fetchone()
    cur.close()
    conn.close()

    logger.info(f"Events in last 2 hours: {count}, last event: {last_event}")

    if count == 0:
        raise ValueError("No traffic events received in last 2 hours! Pipeline may be down.")

    # Push to XCom for downstream tasks
    context["ti"].xcom_push(key="event_count", value=count)
    context["ti"].xcom_push(key="last_event_time", value=str(last_event))
    logger.info(f"Data freshness check passed: {count} events")

# ─────────────────────────────────────────
# Task 2: Compute hourly corridor summaries
# ─────────────────────────────────────────
def compute_hourly_summaries(**context):
    conn = get_conn()
    cur = conn.cursor()

    # Compute per-corridor stats for the last hour
    cur.execute("""
        INSERT INTO corridor_metrics (
            window_start, window_end, corridor,
            avg_speed, avg_jam_factor, total_vehicles,
            congested_segments, total_segments
        )
        SELECT
            date_trunc('hour', NOW()) - INTERVAL '1 hour' AS window_start,
            date_trunc('hour', NOW())                      AS window_end,
            rs.corridor,
            ROUND(AVG(te.current_speed)::numeric, 2)       AS avg_speed,
            ROUND(AVG(te.jam_factor)::numeric, 2)          AS avg_jam_factor,
            COALESCE(SUM(te.vehicle_count), 0)             AS total_vehicles,
            COUNT(CASE WHEN te.jam_factor >= 4.0 THEN 1 END) AS congested_segments,
            COUNT(DISTINCT te.segment_id)                  AS total_segments
        FROM traffic_events te
        JOIN road_segments rs ON te.segment_id = rs.segment_id
        WHERE te.event_time BETWEEN
            date_trunc('hour', NOW()) - INTERVAL '1 hour'
            AND date_trunc('hour', NOW())
        GROUP BY rs.corridor
        ON CONFLICT (window_start, corridor)
        DO UPDATE SET
            avg_speed          = EXCLUDED.avg_speed,
            avg_jam_factor     = EXCLUDED.avg_jam_factor,
            total_vehicles     = EXCLUDED.total_vehicles,
            congested_segments = EXCLUDED.congested_segments,
            total_segments     = EXCLUDED.total_segments
    """)

    rows_affected = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()

    logger.info(f"Upserted {rows_affected} corridor metric rows for last hour")
    context["ti"].xcom_push(key="corridors_updated", value=rows_affected)

# ─────────────────────────────────────────
# Task 3: Detect and log anomalies
# Flags segments with avg speed < 10 km/h
# ─────────────────────────────────────────
def detect_anomalies(**context):
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        INSERT INTO incidents (detected_at, segment_id, incident_type, severity, description)
        SELECT
            NOW(),
            segment_id,
            'ANOMALY',
            CASE
                WHEN AVG(current_speed) < 5  THEN 'HIGH'
                WHEN AVG(current_speed) < 10 THEN 'MEDIUM'
                ELSE 'LOW'
            END,
            CONCAT(
                'Hourly ETL: Low avg speed on ', segment_id,
                ' — ', ROUND(AVG(current_speed)::numeric, 1), ' km/h over last hour'
            )
        FROM traffic_events
        WHERE event_time > NOW() - INTERVAL '1 hour'
        GROUP BY segment_id
        HAVING AVG(current_speed) < 10.0
    """)

    incidents = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()

    if incidents > 0:
        logger.warning(f"ALERT: {incidents} anomalous segments detected this hour!")
    else:
        logger.info("No anomalies detected this hour")

    context["ti"].xcom_push(key="incidents_detected", value=incidents)

# ─────────────────────────────────────────
# Task 4: Log ETL summary
# ─────────────────────────────────────────
def log_etl_summary(**context):
    ti = context["ti"]
    event_count      = ti.xcom_pull(key="event_count",       task_ids="check_freshness")
    corridors        = ti.xcom_pull(key="corridors_updated", task_ids="compute_summaries")
    incidents        = ti.xcom_pull(key="incidents_detected",task_ids="detect_anomalies")
    last_event       = ti.xcom_pull(key="last_event_time",   task_ids="check_freshness")

    summary = f"""
    ========================================
    Hourly ETL Summary — {datetime.now().strftime('%Y-%m-%d %H:%M')}
    ========================================
    Events processed : {event_count}
    Last event time  : {last_event}
    Corridors updated: {corridors}
    Incidents logged : {incidents}
    ========================================
    """
    logger.info(summary)

# ─────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────
with DAG(
    dag_id="hourly_etl_dag",
    default_args=default_args,
    description="Hourly ETL: corridor summaries + anomaly detection",
    schedule_interval="0 * * * *",   # every hour at :00
    start_date=days_ago(1),
    catchup=False,
    tags=["traffic", "etl", "hourly"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_freshness = PythonOperator(
        task_id="check_freshness",
        python_callable=check_data_freshness,
    )

    compute_summaries = PythonOperator(
        task_id="compute_summaries",
        python_callable=compute_hourly_summaries,
    )

    detect_anomaly_task = PythonOperator(
        task_id="detect_anomalies",
        python_callable=detect_anomalies,
    )

    log_summary = PythonOperator(
        task_id="log_summary",
        python_callable=log_etl_summary,
    )

    end = EmptyOperator(task_id="end")

    # Pipeline order
    start >> check_freshness >> compute_summaries >> detect_anomaly_task >> log_summary >> end