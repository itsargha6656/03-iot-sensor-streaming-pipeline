# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Config
# MAGIC Shared settings and helpers for the IoT sensor pipeline. Every other notebook runs this one first with `%run ./00_config`.
# MAGIC
# MAGIC | Setting | Default | Notes |
# MAGIC | --- | --- | --- |
# MAGIC | `catalog` | `workspace` | The default catalog in Databricks Free Edition |
# MAGIC | `schema` | `iot_pipeline` | Created automatically |
# MAGIC | `base_path` | blank | Leave blank to use the Unity Catalog volume `<catalog>.<schema>.landing` (created automatically) |

# COMMAND ----------

from datetime import datetime, timezone

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "iot_pipeline", "Schema")
dbutils.widgets.text("base_path", "", "Landing path override (leave blank)")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
BASE_OVERRIDE = dbutils.widgets.get("base_path").strip()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA} COMMENT 'IoT sensor incremental pipeline portfolio project'")
if not BASE_OVERRIDE:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing COMMENT 'Raw sensor files and stream checkpoints'")

BASE = BASE_OVERRIDE or f"/Volumes/{CATALOG}/{SCHEMA}/landing"
RAW_READINGS = f"{BASE}/raw/readings"      # JSON files, one per hourly batch
RAW_DEVICES = f"{BASE}/raw/devices"        # device reference CSV
CHECKPOINTS = f"{BASE}/_checkpoints"       # Auto Loader / streaming state


def t(name: str) -> str:
    """Fully qualified name for a table in this project's schema."""
    return f"{CATALOG}.{SCHEMA}.{name}"


def log_run(session, task: str, table_name: str, rows: int, status: str = "SUCCESS", message: str = ""):
    """Append one row to the pipeline audit log. Takes the session explicitly so it also works inside foreachBatch."""
    (session.createDataFrame(
            [(task, table_name, int(rows), status, message, datetime.now(timezone.utc))],
            "task string, table_name string, rows_processed long, status string, message string, logged_at timestamp")
        .write.mode("append").saveAsTable(t("pipeline_runs")))


def run_stream_with_schema_retry(start_stream, name: str):
    """Run an availableNow stream; if it stops because the source schema gained a column, restart once.

    Auto Loader (addNewColumns) and Delta streaming sources both stop the stream when they detect a new
    column, after recording it. Restarting picks up the new schema. Returns rows processed.
    """
    for attempt in (1, 2):
        try:
            query = start_stream()
            query.awaitTermination()
            return sum(p["numInputRows"] for p in query.recentProgress)
        except Exception as e:  # noqa: BLE001
            msg = str(e).upper()
            schema_change = any(k in msg for k in ("UNKNOWN_FIELD", "UNKNOWNFIELDEXCEPTION", "SCHEMA CHANGE", "SCHEMA_CHANGE"))
            if attempt == 1 and schema_change:
                print(f"[{name}] new column detected, schema updated; restarting the stream")
                continue
            raise


print(f"Using {CATALOG}.{SCHEMA} | landing path: {BASE}")
