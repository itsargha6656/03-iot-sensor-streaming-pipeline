# IoT Sensor Pipeline: Auto Loader, Streaming MERGE and Anomaly Detection on Databricks

An incremental pipeline for factory sensor data on **Databricks Free Edition**. Simulated devices drop hourly JSON files into a Unity Catalog volume; Auto Loader ingests only new files; a `foreachBatch` stream validates, deduplicates and `MERGE`s readings into Delta; SQL window functions detect temperature anomalies and device health issues; and every run is logged to an audit table.

**Stack:** PySpark Structured Streaming · Auto Loader · Delta Lake · Spark SQL · Unity Catalog volumes · Lakeflow Jobs · matplotlib / AI/BI dashboards

## Architecture

```mermaid
flowchart LR
    G[01 Sensor simulator] -->|hourly JSON files| V[/Volume: landing/raw/]
    V -->|Auto Loader, new files only| B[(bronze_sensor_readings)]
    D[/devices.csv/] --> BD[(bronze_devices)]
    B -->|foreachBatch: validate, dedupe, MERGE| S[(silver_sensor_readings)]
    B -->|failed rules + reason| Q[(silver_quarantine)]
    BD -.enrich.-> S
    S --> GH[(gold_device_hourly)]
    S --> GA[(gold_temperature_anomalies)]
    S & GA --> GD[(gold_device_health)]
    S & Q --> GQ[(gold_data_quality)]
    B & S -.row counts.-> A[(pipeline_runs audit log)]
```

## What this project demonstrates

| Skill | Where |
| --- | --- |
| Incremental ingestion | `02`: Auto Loader with checkpoints and `availableNow`, so each run processes only new files |
| Schema evolution | `firmware_version` appears mid-stream; `addNewColumns` records it and the stream restarts automatically |
| Streaming + Delta MERGE | `03`: `foreachBatch` upserts keyed on `(device_id, event_ts)`, so duplicate resends collapse and late corrections overwrite old values |
| Data quality | Physical-range validation; bad readings quarantined with a reason; accepted vs rejected summary |
| SQL analytics | `04`: rolling z-score anomaly detection with a `WINDOW` clause, `ROW_NUMBER` for latest state, device health rules |
| Observability | `pipeline_runs` audit table written by every task, charted in `05` |
| Python | `01`: a configurable data simulator that injects nulls, faults, duplicates, late data, drift and an offline device |
| Data visualization | `05_visualize` (matplotlib) and `dashboard/dashboard_queries.sql` (AI/BI dashboard) |

## Tables produced (schema `workspace.iot_pipeline`)

| Table | Description |
| --- | --- |
| `bronze_sensor_readings` | Raw readings as ingested, with `_source_file` and `_ingested_at` |
| `bronze_devices` | Device reference data (site, type) |
| `silver_sensor_readings` | Valid, deduplicated, enriched readings: one row per device per timestamp |
| `silver_quarantine` | Rejected readings with `reject_reason` |
| `gold_device_hourly` | Hourly min / avg / max temperature, humidity and battery per device |
| `gold_temperature_anomalies` | Readings more than 3 standard deviations from the device's rolling average |
| `gold_device_health` | Latest status per device: HEALTHY, CHECK SENSOR, LOW BATTERY or OFFLINE |
| `gold_data_quality` | Accepted vs rejected counts by reason |
| `pipeline_runs` | Audit log: task, table, rows processed, timestamp |

## How to run

1. Sign up for [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition).
2. Import this folder: **Workspace → Create → Git folder** (from your GitHub), or **Workspace → Import**.
3. Run `01_generate_sensor_data` → `02_bronze_autoloader` → `03_silver_merge`. **Repeat these three 2 or 3 times**: each round adds new hourly files, and from the second round you'll see schema evolution and late corrections.
4. Run `04_gold_analytics` → `05_visualize`.
5. Orchestrate it: **Jobs & Pipelines → Create → Job** with notebook tasks `01 → 02 → 03 → 04`, each depending on the previous one. Run it a few times with **Run now**, or add an hourly schedule (pause it afterwards to save your Free Edition quota).
6. Optional dashboard: build an AI/BI dashboard from `dashboard/dashboard_queries.sql`.

To start over, drop the schema (`DROP SCHEMA workspace.iot_pipeline CASCADE`), which also removes the volume, its files and checkpoints.

## Screenshots

_Add screenshots of the anomaly chart, the job run graph and the dashboard to `docs/` and link them here._
