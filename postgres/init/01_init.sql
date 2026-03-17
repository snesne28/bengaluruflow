-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ─────────────────────────────────────────
-- Road segments reference table
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS road_segments (
    segment_id      VARCHAR(50) PRIMARY KEY,
    name            VARCHAR(200) NOT NULL,
    corridor        VARCHAR(100),
    lat_start       DECIMAL(9,6),
    lon_start       DECIMAL(9,6),
    lat_end         DECIMAL(9,6),
    lon_end         DECIMAL(9,6),
    free_flow_speed DECIMAL(5,2),   -- km/h
    length_km       DECIMAL(6,3),
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- Seed key Bangalore road segments
INSERT INTO road_segments (segment_id, name, corridor, lat_start, lon_start, lat_end, lon_end, free_flow_speed, length_km)
VALUES
    ('BLR_ORR_001', 'Outer Ring Road - Marathahalli to Bellandur', 'ORR',         12.9591, 77.6974, 12.9279, 77.6771, 60.0, 4.2),
    ('BLR_ORR_002', 'Outer Ring Road - Bellandur to Sarjapur', 'ORR',             12.9279, 77.6771, 12.9082, 77.6840, 60.0, 3.1),
    ('BLR_ORR_003', 'Outer Ring Road - Hebbal to Nagawara', 'ORR',                13.0358, 77.5970, 13.0456, 77.6200, 60.0, 3.8),
    ('BLR_MG_001',  'MG Road - Trinity Circle to Brigade Road', 'MG Road',        12.9762, 77.6033, 12.9719, 77.6088, 40.0, 1.2),
    ('BLR_EF_001',  'Electronic City Flyover - Bommanahalli to EC Phase 1', 'EC', 12.9002, 77.6507, 12.8456, 77.6603, 80.0, 6.5),
    ('BLR_WRD_001', 'Whitefield Road - ITPL to Whitefield', 'Whitefield',         12.9850, 77.7272, 12.9698, 77.7499, 50.0, 3.3),
    ('BLR_HSR_001', 'Hosur Road - Silk Board to Electronic City', 'Hosur Road',   12.9175, 77.6229, 12.8456, 77.6603, 60.0, 8.2),
    ('BLR_BNR_001', 'Bannerghatta Road - JP Nagar to Bannerghatta', 'BNR',        12.9082, 77.5850, 12.8630, 77.5970, 50.0, 5.4),
    ('BLR_KGR_001', 'Kanakapura Road - Jayanagar to Banashankari', 'KGR',         12.9302, 77.5825, 12.9102, 77.5740, 50.0, 3.1),
    ('BLR_TML_001', 'Tumkur Road - Yeshwanthpur to Nelamangala', 'Tumkur Road',   13.0280, 77.5540, 13.1002, 77.4850, 70.0, 12.0)
ON CONFLICT (segment_id) DO NOTHING;

-- ─────────────────────────────────────────
-- Real-time traffic events (hypertable)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS traffic_events (
    event_time      TIMESTAMPTZ NOT NULL,
    segment_id      VARCHAR(50) NOT NULL,
    current_speed   DECIMAL(5,2),   -- km/h
    free_flow_speed DECIMAL(5,2),   -- km/h
    jam_factor      DECIMAL(4,2),   -- 0-10 scale
    vehicle_count   INTEGER,
    congestion_level VARCHAR(10),   -- FREE, SLOW, HEAVY, BLOCKED
    source          VARCHAR(20),    -- HERE, SYNTHETIC
    raw_payload     JSONB
);

-- Convert to TimescaleDB hypertable (partitioned by week)
SELECT create_hypertable('traffic_events', 'event_time',
    chunk_time_interval => INTERVAL '1 week',
    if_not_exists => TRUE
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_traffic_segment_time
    ON traffic_events (segment_id, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_traffic_congestion
    ON traffic_events (congestion_level, event_time DESC);

-- ─────────────────────────────────────────
-- Weather events (hypertable)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS weather_events (
    event_time      TIMESTAMPTZ NOT NULL,
    temperature_c   DECIMAL(4,1),
    humidity_pct    DECIMAL(4,1),
    precipitation_mm DECIMAL(5,2),
    wind_speed_kmh  DECIMAL(5,1),
    weather_code    INTEGER,
    weather_desc    VARCHAR(100)
);

SELECT create_hypertable('weather_events', 'event_time',
    chunk_time_interval => INTERVAL '1 month',
    if_not_exists => TRUE
);

-- ─────────────────────────────────────────
-- Aggregated corridor metrics (materialized)
-- Refreshed every 5 min by Airflow
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS corridor_metrics (
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    corridor        VARCHAR(100) NOT NULL,
    avg_speed       DECIMAL(5,2),
    avg_jam_factor  DECIMAL(4,2),
    total_vehicles  INTEGER,
    congested_segments INTEGER,
    total_segments  INTEGER,
    PRIMARY KEY (window_start, corridor)
);

-- ─────────────────────────────────────────
-- Incident log
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS incidents (
    incident_id     SERIAL PRIMARY KEY,
    detected_at     TIMESTAMPTZ NOT NULL,
    segment_id      VARCHAR(50),
    incident_type   VARCHAR(50),   -- ANOMALY, ACCIDENT, ROADBLOCK
    severity        VARCHAR(20),   -- LOW, MEDIUM, HIGH
    description     TEXT,
    resolved_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ─────────────────────────────────────────
-- Continuous aggregate: 5-min traffic summary
-- (TimescaleDB feature — auto-updates)
-- ─────────────────────────────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS traffic_5min
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('5 minutes', event_time) AS bucket,
    segment_id,
    AVG(current_speed)   AS avg_speed,
    AVG(jam_factor)      AS avg_jam_factor,
    SUM(vehicle_count)   AS total_vehicles,
    COUNT(*)             AS reading_count
FROM traffic_events
GROUP BY bucket, segment_id
WITH NO DATA;

-- Refresh policy: keep last 7 days up to date automatically
SELECT add_continuous_aggregate_policy('traffic_5min',
    start_offset => INTERVAL '7 days',
    end_offset   => INTERVAL '5 minutes',
    schedule_interval => INTERVAL '5 minutes',
    if_not_exists => TRUE
);