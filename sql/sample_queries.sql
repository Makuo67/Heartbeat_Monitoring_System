-- ============================================================
-- Sample Analytical Queries — Heartbeat Monitoring System
-- ============================================================

-- ─── Basic counts ─────────────────────────────────────────────

-- Total readings ingested
SELECT COUNT(*) AS total_readings FROM heartbeat_readings;

-- Readings by status
SELECT status, COUNT(*) AS count
FROM heartbeat_readings
GROUP BY status
ORDER BY count DESC;

-- Active customers in the last 5 minutes
SELECT COUNT(DISTINCT customer_id) AS active_customers
FROM heartbeat_readings
WHERE recorded_at > NOW() - INTERVAL '5 minutes';

-- ─── Anomaly analysis ─────────────────────────────────────────

-- Anomaly rate over the last hour (per 5-min window)
SELECT
    time_bucket('5 minutes', recorded_at) AS window,
    COUNT(*) FILTER (WHERE status != 'normal') AS anomalies,
    COUNT(*)                                   AS total,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE status != 'normal') / COUNT(*), 2
    ) AS anomaly_pct
FROM heartbeat_readings
WHERE recorded_at > NOW() - INTERVAL '1 hour'
GROUP BY window
ORDER BY window DESC;

-- Top 10 customers with most anomalies today
SELECT
    c.name,
    COUNT(*) AS anomaly_count
FROM heartbeat_readings r
JOIN customers c USING (customer_id)
WHERE r.status != 'normal'
  AND r.recorded_at > NOW() - INTERVAL '24 hours'
GROUP BY c.name
ORDER BY anomaly_count DESC
LIMIT 10;

-- ─── Time-series analysis ─────────────────────────────────────

-- Average heart rate per minute (last hour)
SELECT
    time_bucket('1 minute', recorded_at) AS minute,
    ROUND(AVG(heart_rate), 1)            AS avg_bpm,
    MAX(heart_rate)                      AS max_bpm,
    MIN(heart_rate)                      AS min_bpm,
    COUNT(*)                             AS readings
FROM heartbeat_readings
WHERE recorded_at > NOW() - INTERVAL '1 hour'
GROUP BY minute
ORDER BY minute DESC;

-- Heart rate trend per customer over last 30 minutes
SELECT
    c.name,
    time_bucket('5 minutes', r.recorded_at) AS window,
    ROUND(AVG(r.heart_rate), 1)             AS avg_bpm
FROM heartbeat_readings r
JOIN customers c USING (customer_id)
WHERE r.recorded_at > NOW() - INTERVAL '30 minutes'
GROUP BY c.name, window
ORDER BY c.name, window DESC;

-- ─── Using the continuous aggregate ──────────────────────────

-- Customers with consistently high average HR (last hour)
SELECT
    c.name,
    c.activity_level,
    ROUND(AVG(m.avg_hr), 1) AS overall_avg
FROM heartbeat_1min m
JOIN customers c USING (customer_id)
WHERE m.bucket > NOW() - INTERVAL '1 hour'
GROUP BY c.name, c.activity_level
HAVING AVG(m.avg_hr) > 90
ORDER BY overall_avg DESC;

-- ─── Latest state per customer ────────────────────────────────
SELECT * FROM v_latest_readings ORDER BY recorded_at DESC LIMIT 20;

-- All anomalies in the last 10 minutes
SELECT * FROM v_anomalies
WHERE recorded_at > NOW() - INTERVAL '10 minutes'
ORDER BY recorded_at DESC;
