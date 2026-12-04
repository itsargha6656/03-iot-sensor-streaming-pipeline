-- AI/BI dashboard datasets for the IoT sensor pipeline
-- In Databricks: Dashboards > Create dashboard > Data tab > "Create from SQL", paste one query per dataset.

-- Dataset: fleet_status  (counters or bar: devices per status)
SELECT status, COUNT(*) AS devices
FROM workspace.iot_pipeline.gold_device_health
GROUP BY status;

-- Dataset: device_health  (table with conditional colour on status)
SELECT device_id, site, device_type, status, last_seen, minutes_since_last_reading, battery_pct, anomalies, firmware_version
FROM workspace.iot_pipeline.gold_device_health
ORDER BY CASE status WHEN 'OFFLINE' THEN 1 WHEN 'LOW BATTERY' THEN 2 WHEN 'CHECK SENSOR' THEN 3 ELSE 4 END, device_id;

-- Dataset: hourly_temp  (line chart: x = hour, y = avg_temp_c, color = device_id; add a device_id filter)
SELECT device_id, site, hour, avg_temp_c, min_temp_c, max_temp_c
FROM workspace.iot_pipeline.gold_device_hourly
ORDER BY hour;

-- Dataset: anomalies  (scatter: x = event_ts, y = temperature_c, color = direction; or a table)
SELECT device_id, site, event_ts, temperature_c, rolling_avg_c, z_score, direction
FROM workspace.iot_pipeline.gold_temperature_anomalies
ORDER BY event_ts DESC;

-- Dataset: data_quality  (bar: x = reason, y = readings)
SELECT outcome, reason, readings
FROM workspace.iot_pipeline.gold_data_quality;

-- Dataset: pipeline_runs  (bar: x = logged_at, y = rows_processed, color = table_name)
SELECT task, table_name, rows_processed, status, logged_at
FROM workspace.iot_pipeline.pipeline_runs
ORDER BY logged_at DESC;
