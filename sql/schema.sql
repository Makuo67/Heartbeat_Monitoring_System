-- ============================================================
-- Heartbeat Monitoring System — Database Schema
-- TimescaleDB (PostgreSQL 15)
-- ============================================================

-- TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- ─────────────────────────────────────────────────────────────
-- Customers
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS customers (
    customer_id    UUID         PRIMARY KEY,
    name           VARCHAR(255) NOT NULL,
    age            SMALLINT     NOT NULL CHECK (age BETWEEN 1 AND 150),
    activity_level VARCHAR(20)  NOT NULL
        CHECK (activity_level IN ('sedentary', 'moderate', 'active', 'athlete')),
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ─────────────────────────────────────────────────────────────
-- Heart rate status type
-- ─────────────────────────────────────────────────────────────
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'heart_rate_status') THEN
        CREATE TYPE heart_rate_status AS ENUM (
            'normal',
            'bradycardia',
            'tachycardia',
            'critical_low',
            'critical_high'
        );
    END IF;
END $$;

-- ─────────────────────────────────────────────────────────────
-- Heartbeat readings — hypertable (time-series)
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS heartbeat_readings (
    reading_id  UUID              NOT NULL,
    customer_id UUID              NOT NULL REFERENCES customers (customer_id),
    heart_rate  SMALLINT          NOT NULL CHECK (heart_rate BETWEEN 1 AND 300),
    status      heart_rate_status NOT NULL DEFAULT 'normal',
    recorded_at TIMESTAMPTZ       NOT NULL DEFAULT NOW(),
    PRIMARY KEY (reading_id, recorded_at)
);

SELECT create_hypertable(
    'heartbeat_readings',
    'recorded_at',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists       => TRUE
);

-- Retain 90 days of raw readings
SELECT add_retention_policy(
    'heartbeat_readings',
    INTERVAL '90 days',
    if_not_exists => TRUE
);

-- ─────────────────────────────────────────────────────────────
-- Indexes
-- ─────────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_hr_customer_time
    ON heartbeat_readings (customer_id, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_hr_status_time
    ON heartbeat_readings (status, recorded_at DESC)
    WHERE status != 'normal';

-- ─────────────────────────────────────────────────────────────
-- Continuous aggregate: 1-minute stats per customer
-- ─────────────────────────────────────────────────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS heartbeat_1min
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute'::INTERVAL, recorded_at) AS bucket,
    customer_id,
    AVG(heart_rate)::SMALLINT AS avg_hr,
    MAX(heart_rate)           AS max_hr,
    MIN(heart_rate)           AS min_hr,
    COUNT(*)                  AS reading_count
FROM heartbeat_readings
GROUP BY bucket, customer_id
WITH NO DATA;

SELECT add_continuous_aggregate_policy(
    'heartbeat_1min',
    start_offset      => INTERVAL '10 minutes',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists     => TRUE
);

-- ─────────────────────────────────────────────────────────────
-- Views
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW v_anomalies AS
SELECT
    r.reading_id,
    c.customer_id,
    c.name           AS customer_name,
    c.age,
    c.activity_level,
    r.heart_rate,
    r.status,
    r.recorded_at
FROM heartbeat_readings r
JOIN customers c USING (customer_id)
WHERE r.status != 'normal';

CREATE OR REPLACE VIEW v_latest_readings AS
SELECT DISTINCT ON (r.customer_id)
    r.customer_id,
    c.name,
    r.heart_rate,
    r.status,
    r.recorded_at
FROM heartbeat_readings r
JOIN customers c USING (customer_id)
ORDER BY r.customer_id, r.recorded_at DESC;
