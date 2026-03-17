"""
weekly_report_dag.py
---------------------
Runs every Monday at 06:00 UTC (11:30 IST).
Generates a weekly traffic performance report for Bangalore.
Computes worst corridors, peak hours, incident summary.

Schedule: Every Monday at 06:00 UTC
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
import psycopg2
import logging
import json

logger = logging.getLogger(__name__)

default_args = {
    "owner":            "traffic-pipeline",
    "depends_on_past":  False,
    "email_on_failure": False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=15),
}

def get_conn():
    return psycopg2.connect(
        host="postgres", port=5432,
        dbname="traffic_db",
        user="traffic_user",
        password="traffic_pass"
    )

# ─────────────────────────────────────────
# Task 1: Worst corridors this week
# ─────────────────────────────────────────
def analyze_worst_corridors(**context):
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        SELECT
            rs.corridor,
            ROUND(AVG(te.current_speed)::numeric, 2)  AS avg_speed,
            ROUND(AVG(te.jam_factor)::numeric, 2)      AS avg_jam,
            ROUND(MIN(te.current_speed)::numeric, 2)   AS min_speed,
            COUNT(CASE WHEN te.jam_factor >= 7.0 THEN 1 END) AS heavy_events,
            COUNT(*) AS total_events
        FROM traffic_events te
        JOIN road_segments rs ON te.segment_id = rs.segment_id
        WHERE te.event_time > NOW() - INTERVAL '7 days'
        GROUP BY rs.corridor
        ORDER BY avg_jam DESC, avg_speed ASC
    """)

    rows = cur.fetchall()
    cur.close()
    conn.close()

    corridors = []
    for row in rows:
        corridors.append({
            "corridor":     row[0],
            "avg_speed":    float(row[1]) if row[1] else 0,
            "avg_jam":      float(row[2]) if row[2] else 0,
            "min_speed":    float(row[3]) if row[3] else 0,
            "heavy_events": row[4],
            "total_events": row[5],
        })

    logger.info(f"Worst corridor this week: {corridors[0]['corridor'] if corridors else 'N/A'}")
    context["ti"].xcom_push(key="corridor_stats", value=json.dumps(corridors))

# ─────────────────────────────────────────
# Task 2: Peak hour analysis
# ─────────────────────────────────────────
def analyze_peak_hours(**context):
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        SELECT
            EXTRACT(HOUR FROM event_time AT TIME ZONE 'Asia/Kolkata') AS hour_ist,
            ROUND(AVG(current_speed)::numeric, 2)  AS avg_speed,
            ROUND(AVG(jam_factor)::numeric, 2)      AS avg_jam,
            COUNT(*) AS event_count
        FROM traffic_events
        WHERE event_time > NOW() - INTERVAL '7 days'
        GROUP BY hour_ist
        ORDER BY avg_jam DESC
        LIMIT 5
    """)

    rows = cur.fetchall()
    cur.close()
    conn.close()

    peak_hours = []
    for row in rows:
        peak_hours.append({
            "hour_ist":    int(row[0]),
            "avg_speed":   float(row[1]) if row[1] else 0,
            "avg_jam":     float(row[2]) if row[2] else 0,
            "event_count": row[3],
        })

    peak_hour_labels = [f"{h['hour_ist']:02d}:00" for h in peak_hours]
    logger.info(f"Top 5 congested hours (IST): {peak_hour_labels}")
    context["ti"].xcom_push(key="peak_hours", value=json.dumps(peak_hours))

# ─────────────────────────────────────────
# Task 3: Incident summary
# ─────────────────────────────────────────
def summarize_incidents(**context):
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        SELECT
            severity,
            COUNT(*) AS count,
            COUNT(DISTINCT segment_id) AS affected_segments
        FROM incidents
        WHERE detected_at > NOW() - INTERVAL '7 days'
        GROUP BY severity
        ORDER BY
            CASE severity
                WHEN 'HIGH'   THEN 1
                WHEN 'MEDIUM' THEN 2
                WHEN 'LOW'    THEN 3
            END
    """)
    rows = cur.fetchall()

    # Most affected segment
    cur.execute("""
        SELECT segment_id, COUNT(*) AS incident_count
        FROM incidents
        WHERE detected_at > NOW() - INTERVAL '7 days'
        GROUP BY segment_id
        ORDER BY incident_count DESC
        LIMIT 1
    """)
    worst_segment = cur.fetchone()

    cur.close()
    conn.close()

    incident_summary = {s[0]: {"count": s[1], "affected_segments": s[2]} for s in rows}
    total_incidents = sum(v["count"] for v in incident_summary.values())

    logger.info(f"Total incidents this week: {total_incidents}")
    context["ti"].xcom_push(key="incident_summary", value=json.dumps(incident_summary))
    context["ti"].xcom_push(key="worst_segment",    value=str(worst_segment))
    context["ti"].xcom_push(key="total_incidents",  value=total_incidents)

# ─────────────────────────────────────────
# Task 4: Generate weekly report
# ─────────────────────────────────────────
def generate_weekly_report(**context):
    ti = context["ti"]
    corridor_stats   = json.loads(ti.xcom_pull(key="corridor_stats",   task_ids="analyze_worst_corridors"))
    peak_hours       = json.loads(ti.xcom_pull(key="peak_hours",       task_ids="analyze_peak_hours"))
    incident_summary = json.loads(ti.xcom_pull(key="incident_summary", task_ids="summarize_incidents"))
    total_incidents  = ti.xcom_pull(key="total_incidents",             task_ids="summarize_incidents")
    worst_segment    = ti.xcom_pull(key="worst_segment",               task_ids="summarize_incidents")

    week_end   = datetime.now().strftime('%Y-%m-%d')
    week_start = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d')

    report = f"""
╔══════════════════════════════════════════════════════════════╗
║     BANGALORE TRAFFIC ANALYTICS — WEEKLY REPORT             ║
║     Period: {week_start} to {week_end}                      ║
╚══════════════════════════════════════════════════════════════╝

CORRIDOR PERFORMANCE (worst to best)
─────────────────────────────────────
"""
    for i, c in enumerate(corridor_stats[:5], 1):
        report += f"  {i}. {c['corridor']:<15} avg speed: {c['avg_speed']:>6.1f} km/h | jam: {c['avg_jam']:.1f}/10 | heavy events: {c['heavy_events']}\n"

    report += f"""
PEAK CONGESTION HOURS (IST)
────────────────────────────
"""
    for h in peak_hours:
        bar = "█" * int(h["avg_jam"] * 3)
        report += f"  {h['hour_ist']:02d}:00  {bar:<30} jam={h['avg_jam']:.1f} speed={h['avg_speed']:.0f}km/h\n"

    report += f"""
INCIDENT SUMMARY
─────────────────
  Total incidents   : {total_incidents}
  Most affected     : {worst_segment}
"""
    for severity, data in incident_summary.items():
        report += f"  {severity:<8}: {data['count']} incidents across {data['affected_segments']} segments\n"

    report += """
══════════════════════════════════════════════════════════════
"""
    logger.info(report)

    # Store report in PostgreSQL variable table for Airflow UI visibility
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO incidents (detected_at, segment_id, incident_type, severity, description)
        VALUES (NOW(), 'SYSTEM', 'WEEKLY_REPORT', 'LOW', %s)
    """, (report[:500],))
    conn.commit()
    cur.close()
    conn.close()

# ─────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────
with DAG(
    dag_id="weekly_report_dag",
    default_args=default_args,
    description="Weekly: corridor analysis, peak hours, incident report",
    schedule_interval="0 6 * * 1",   # Every Monday at 06:00 UTC
    start_date=days_ago(7),
    catchup=False,
    tags=["traffic", "report", "weekly"],
) as dag:

    start = EmptyOperator(task_id="start")

    worst_corridors = PythonOperator(
        task_id="analyze_worst_corridors",
        python_callable=analyze_worst_corridors,
    )

    peak_hours_task = PythonOperator(
        task_id="analyze_peak_hours",
        python_callable=analyze_peak_hours,
    )

    incidents_task = PythonOperator(
        task_id="summarize_incidents",
        python_callable=summarize_incidents,
    )

    report_task = PythonOperator(
        task_id="generate_weekly_report",
        python_callable=generate_weekly_report,
    )

    end = EmptyOperator(task_id="end")

    # All 3 analyses run in parallel, then generate report
    start >> [worst_corridors, peak_hours_task, incidents_task] >> report_task >> end