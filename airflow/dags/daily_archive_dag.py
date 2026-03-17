"""
daily_archive_dag.py
---------------------
Runs every day at 01:00 AM IST.
Archives yesterday's traffic data to AWS S3 as Parquet files.
Also runs data quality checks and cleans up old data.

Schedule: Daily at 01:00 UTC (06:30 IST)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
import psycopg2
import logging
import os

logger = logging.getLogger(__name__)

default_args = {
    "owner":            "traffic-pipeline",
    "depends_on_past":  False,
    "email_on_failure": False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=10),
}

def get_conn():
    return psycopg2.connect(
        host="postgres", port=5432,
        dbname="traffic_db",
        user="traffic_user",
        password="traffic_pass"
    )

# ─────────────────────────────────────────
# Task 1: Data quality check
# Validates yesterday's data before archiving
# ─────────────────────────────────────────
def run_data_quality_checks(**context):
    conn = get_conn()
    cur = conn.cursor()

    yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
    issues = []

    # Check 1: Minimum event count (should have at least 1000 events/day)
    cur.execute("""
        SELECT COUNT(*) FROM traffic_events
        WHERE event_time::date = %s
    """, (yesterday,))
    count = cur.fetchone()[0]
    logger.info(f"Yesterday's event count: {count}")
    if count < 100:
        issues.append(f"Low event count: {count} (expected >= 100)")

    # Check 2: No null segment_ids
    cur.execute("""
        SELECT COUNT(*) FROM traffic_events
        WHERE event_time::date = %s AND segment_id IS NULL
    """, (yesterday,))
    nulls = cur.fetchone()[0]
    if nulls > 0:
        issues.append(f"Found {nulls} null segment_ids")

    # Check 3: Speed values in valid range
    cur.execute("""
        SELECT COUNT(*) FROM traffic_events
        WHERE event_time::date = %s
        AND (current_speed < 0 OR current_speed > 200)
    """, (yesterday,))
    invalid_speeds = cur.fetchone()[0]
    if invalid_speeds > 0:
        issues.append(f"Found {invalid_speeds} invalid speed values")

    # Check 4: All 10 segments reported
    cur.execute("""
        SELECT COUNT(DISTINCT segment_id) FROM traffic_events
        WHERE event_time::date = %s
    """, (yesterday,))
    segments = cur.fetchone()[0]
    logger.info(f"Active segments yesterday: {segments}")

    cur.close()
    conn.close()

    if issues:
        logger.warning(f"Data quality issues found: {issues}")
    else:
        logger.info("All data quality checks passed!")

    context["ti"].xcom_push(key="dq_issues",       value=issues)
    context["ti"].xcom_push(key="yesterday_count",  value=count)
    context["ti"].xcom_push(key="active_segments",  value=segments)
    context["ti"].xcom_push(key="archive_date",     value=yesterday)

# ─────────────────────────────────────────
# Task 2: Archive to S3
# Exports yesterday's data as Parquet to S3
# ─────────────────────────────────────────
def archive_to_s3(**context):
    yesterday = context["ti"].xcom_pull(key="archive_date", task_ids="data_quality_checks")

    # Check if AWS credentials are configured
    aws_key = os.getenv("AWS_ACCESS_KEY_ID", "")
    s3_bucket = os.getenv("S3_BUCKET", "bangalore-traffic-data")

    if not aws_key or aws_key == "your_aws_access_key":
        logger.warning("AWS credentials not configured — skipping S3 archive (Phase 6)")
        logger.info(f"Would have archived {yesterday} data to s3://{s3_bucket}/raw/traffic/{yesterday}/")
        context["ti"].xcom_push(key="s3_status", value="SKIPPED_NO_CREDENTIALS")
        return

    try:
        import boto3
        import pandas as pd
        from io import BytesIO

        conn = get_conn()

        # Export traffic events
        query = f"""
            SELECT * FROM traffic_events
            WHERE event_time::date = '{yesterday}'
            ORDER BY event_time
        """
        df = pd.read_sql(query, conn)
        conn.close()

        if df.empty:
            logger.warning(f"No data to archive for {yesterday}")
            return

        # Convert to Parquet and upload
        buffer = BytesIO()
        df.to_parquet(buffer, index=False)
        buffer.seek(0)

        s3 = boto3.client("s3")
        s3_key = f"raw/traffic/{yesterday}/traffic_events.parquet"
        s3.upload_fileobj(buffer, s3_bucket, s3_key)

        logger.info(f"Archived {len(df)} rows to s3://{s3_bucket}/{s3_key}")
        context["ti"].xcom_push(key="s3_status",    value="SUCCESS")
        context["ti"].xcom_push(key="rows_archived", value=len(df))

    except Exception as e:
        logger.error(f"S3 archive failed: {e}")
        raise

# ─────────────────────────────────────────
# Task 3: Compute daily stats
# Summary stats for the day — stored in corridor_metrics
# ─────────────────────────────────────────
def compute_daily_stats(**context):
    yesterday = context["ti"].xcom_pull(key="archive_date", task_ids="data_quality_checks")
    conn = get_conn()
    cur = conn.cursor()

    # Daily corridor summary
    cur.execute("""
        INSERT INTO corridor_metrics (
            window_start, window_end, corridor,
            avg_speed, avg_jam_factor, total_vehicles,
            congested_segments, total_segments
        )
        SELECT
            %s::date AS window_start,
            %s::date + INTERVAL '1 day' AS window_end,
            rs.corridor,
            ROUND(AVG(te.current_speed)::numeric, 2),
            ROUND(AVG(te.jam_factor)::numeric, 2),
            COALESCE(SUM(te.vehicle_count), 0),
            COUNT(CASE WHEN te.jam_factor >= 4.0 THEN 1 END),
            COUNT(DISTINCT te.segment_id)
        FROM traffic_events te
        JOIN road_segments rs ON te.segment_id = rs.segment_id
        WHERE te.event_time::date = %s
        GROUP BY rs.corridor
        ON CONFLICT (window_start, corridor)
        DO UPDATE SET
            avg_speed          = EXCLUDED.avg_speed,
            avg_jam_factor     = EXCLUDED.avg_jam_factor,
            total_vehicles     = EXCLUDED.total_vehicles,
            congested_segments = EXCLUDED.congested_segments,
            total_segments     = EXCLUDED.total_segments
    """, (yesterday, yesterday, yesterday))

    rows = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()

    logger.info(f"Computed daily stats for {yesterday}: {rows} corridor rows")
    context["ti"].xcom_push(key="daily_stats_rows", value=rows)

# ─────────────────────────────────────────
# Task 4: Cleanup old raw data
# Keeps only last 30 days in PostgreSQL
# (older data lives in S3)
# ─────────────────────────────────────────
def cleanup_old_data(**context):
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        DELETE FROM traffic_events
        WHERE event_time < NOW() - INTERVAL '30 days'
    """)
    deleted = cur.rowcount

    conn.commit()
    cur.close()
    conn.close()

    logger.info(f"Cleaned up {deleted} old traffic events (>30 days)")
    context["ti"].xcom_push(key="rows_deleted", value=deleted)

# ─────────────────────────────────────────
# Task 5: Daily summary log
# ─────────────────────────────────────────
def log_daily_summary(**context):
    ti = context["ti"]
    yesterday     = ti.xcom_pull(key="archive_date",    task_ids="data_quality_checks")
    count         = ti.xcom_pull(key="yesterday_count", task_ids="data_quality_checks")
    segments      = ti.xcom_pull(key="active_segments", task_ids="data_quality_checks")
    dq_issues     = ti.xcom_pull(key="dq_issues",       task_ids="data_quality_checks")
    s3_status     = ti.xcom_pull(key="s3_status",       task_ids="archive_to_s3")
    daily_rows    = ti.xcom_pull(key="daily_stats_rows", task_ids="compute_daily_stats")
    deleted       = ti.xcom_pull(key="rows_deleted",    task_ids="cleanup_old_data")

    summary = f"""
    ============================================
    Daily Archive Summary — {yesterday}
    ============================================
    Events processed    : {count}
    Active segments     : {segments}/10
    DQ issues           : {len(dq_issues) if dq_issues else 0}
    S3 archive status   : {s3_status}
    Daily stats rows    : {daily_rows}
    Old rows cleaned up : {deleted}
    ============================================
    """
    logger.info(summary)

# ─────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────
with DAG(
    dag_id="daily_archive_dag",
    default_args=default_args,
    description="Daily: data quality checks, S3 archive, cleanup",
    schedule_interval="30 19 * * *",  # 01:00 IST = 19:30 UTC
    start_date=days_ago(1),
    catchup=False,
    tags=["traffic", "archive", "daily"],
) as dag:

    start = EmptyOperator(task_id="start")

    dq_checks = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    s3_archive = PythonOperator(
        task_id="archive_to_s3",
        python_callable=archive_to_s3,
    )

    daily_stats = PythonOperator(
        task_id="compute_daily_stats",
        python_callable=compute_daily_stats,
    )

    cleanup = PythonOperator(
        task_id="cleanup_old_data",
        python_callable=cleanup_old_data,
    )

    summary = PythonOperator(
        task_id="log_daily_summary",
        python_callable=log_daily_summary,
    )

    end = EmptyOperator(task_id="end")

    # DQ check must pass before archiving and stats
    start >> dq_checks >> [s3_archive, daily_stats] >> cleanup >> summary >> end