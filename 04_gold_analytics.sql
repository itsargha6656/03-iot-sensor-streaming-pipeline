-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Gold: hourly metrics, anomaly detection and device health
-- MAGIC
-- MAGIC | Table | What it answers |
-- MAGIC | --- | --- |
-- MAGIC | `gold_device_hourly` | How did each sensor behave each hour? |
-- MAGIC | `gold_temperature_anomalies` | Which readings are more than 3 standard deviations from that sensor's recent average? |
-- MAGIC | `gold_device_health` | Which devices are offline, low on battery or misbehaving right now? |
-- MAGIC | `gold_data_quality` | How much incoming data was rejected, and why? |
-- MAGIC
-- MAGIC If you changed the catalog or schema in `00_config`, change the `USE` lines below too.

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA iot_pipeline;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_device_hourly
COMMENT 'Per-device hourly sensor statistics'
AS
SELECT
  device_id,
  site,
  device_type,
  date_trunc('HOUR', event_ts)      AS hour,
  COUNT(*)                          AS readings,
  ROUND(AVG(temperature_c), 2)      AS avg_temp_c,
  ROUND(MIN(temperature_c), 2)      AS min_temp_c,
  ROUND(MAX(temperature_c), 2)      AS max_temp_c,
  ROUND(AVG(humidity_pct), 1)       AS avg_humidity_pct,
  ROUND(MIN(battery_pct), 1)        AS min_battery_pct
FROM silver_sensor_readings
GROUP BY device_id, site, device_type, date_trunc('HOUR', event_ts);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Rolling z-score anomaly detection
-- MAGIC Each reading is compared with the same sensor's previous 24 readings (about 2 hours).

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_temperature_anomalies
COMMENT 'Readings more than 3 standard deviations from the rolling average for that sensor'
AS
WITH scored AS (
  SELECT
    device_id, site, device_type, event_ts, temperature_c,
    AVG(temperature_c)    OVER w AS rolling_avg,
    STDDEV(temperature_c) OVER w AS rolling_std,
    COUNT(*)              OVER w AS window_size
  FROM silver_sensor_readings
  WINDOW w AS (PARTITION BY device_id ORDER BY event_ts ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING)
)
SELECT
  device_id, site, device_type, event_ts, temperature_c,
  ROUND(rolling_avg, 2)                                  AS rolling_avg_c,
  ROUND(rolling_std, 2)                                  AS rolling_std_c,
  ROUND((temperature_c - rolling_avg) / rolling_std, 2)  AS z_score,
  CASE WHEN temperature_c > rolling_avg THEN 'spike' ELSE 'drop' END AS direction
FROM scored
WHERE window_size >= 12
  AND rolling_std > 0
  AND ABS((temperature_c - rolling_avg) / rolling_std) > 3;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Device health snapshot

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_device_health
COMMENT 'Latest status per device'
AS
WITH latest AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY device_id ORDER BY event_ts DESC) AS rn
  FROM silver_sensor_readings
),
fleet AS (
  SELECT MAX(event_ts) AS fleet_latest FROM silver_sensor_readings
),
anomaly_counts AS (
  SELECT device_id, COUNT(*) AS anomalies FROM gold_temperature_anomalies GROUP BY device_id
)
SELECT
  l.device_id,
  l.site,
  l.device_type,
  l.firmware_version,
  l.event_ts                                                          AS last_seen,
  l.battery_pct,
  CAST((unix_timestamp(f.fleet_latest) - unix_timestamp(l.event_ts)) / 60 AS INT) AS minutes_since_last_reading,
  COALESCE(a.anomalies, 0)                                            AS anomalies,
  CASE
    WHEN (unix_timestamp(f.fleet_latest) - unix_timestamp(l.event_ts)) / 60 > 60 THEN 'OFFLINE'
    WHEN l.battery_pct < 20                                                     THEN 'LOW BATTERY'
    WHEN COALESCE(a.anomalies, 0) >= 3                                          THEN 'CHECK SENSOR'
    ELSE 'HEALTHY'
  END                                                                 AS status
FROM latest l
CROSS JOIN fleet f
LEFT JOIN anomaly_counts a ON l.device_id = a.device_id
WHERE l.rn = 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Data-quality summary

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_data_quality
COMMENT 'Accepted vs rejected readings, by reason'
AS
SELECT 'accepted' AS outcome, 'passed all rules' AS reason, COUNT(*) AS readings FROM silver_sensor_readings
UNION ALL
SELECT 'rejected', reject_reason, COUNT(*) FROM silver_quarantine GROUP BY reject_reason;

-- COMMAND ----------

SELECT status, COUNT(*) AS devices FROM gold_device_health GROUP BY status ORDER BY devices DESC;
