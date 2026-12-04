# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: validate, deduplicate and MERGE (foreachBatch)
# MAGIC
# MAGIC Streams only the **new** bronze rows and, for each micro-batch:
# MAGIC
# MAGIC 1. casts types and validates each reading against physical limits,
# MAGIC 2. sends failing rows to `silver_quarantine` with a reason,
# MAGIC 3. removes duplicate resends, keeping the latest copy of each `(device_id, event_ts)`,
# MAGIC 4. enriches with device site and type,
# MAGIC 5. upserts with a Delta `MERGE`, so late corrections overwrite the earlier value.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import uuid

from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

RUN_ID = str(uuid.uuid4())[:8]   # tags this run's rows in the audit log

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {t('silver_sensor_readings')} (
  device_id        STRING,
  event_ts         TIMESTAMP,
  temperature_c    DOUBLE,
  humidity_pct     DOUBLE,
  pressure_hpa     DOUBLE,
  battery_pct      DOUBLE,
  firmware_version STRING,
  site             STRING,
  device_type      STRING,
  _source_file     STRING,
  _ingested_at     TIMESTAMP,
  _processed_at    TIMESTAMP
)
CLUSTER BY (device_id, event_ts)
TBLPROPERTIES (delta.enableChangeDataFeed = true)
COMMENT 'Validated, deduplicated sensor readings: one row per device per timestamp'
""")

SILVER_COLUMNS = [f.name for f in spark.table(t("silver_sensor_readings")).schema]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validation rules

# COMMAND ----------

reject_reason = (
    F.when(F.col("device_id").isNull(), "missing device_id")
     .when(F.col("event_ts").isNull(), "bad timestamp")
     .when(F.col("temperature_c").isNull(), "missing temperature")
     .when(~F.col("temperature_c").between(-40, 125), "temperature outside sensor range")
     .when(F.col("humidity_pct").isNull() | ~F.col("humidity_pct").between(0, 100), "humidity outside 0-100")
     .when(F.col("battery_pct").isNull() | ~F.col("battery_pct").between(0, 100), "battery outside 0-100")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Per-batch processing

# COMMAND ----------

def process_batch(batch_df, batch_id):
    session = batch_df.sparkSession            # always use the batch's own session inside foreachBatch
    if "firmware_version" not in batch_df.columns:
        batch_df = batch_df.withColumn("firmware_version", F.lit(None).cast("string"))

    typed = (batch_df
        .withColumn("event_ts", F.to_timestamp(F.col("event_time").cast("string")))
        .withColumn("temperature_c", F.col("temperature_c").cast("double"))
        .withColumn("humidity_pct", F.col("humidity_pct").cast("double"))
        .withColumn("pressure_hpa", F.col("pressure_hpa").cast("double"))
        .withColumn("battery_pct", F.col("battery_pct").cast("double"))
        .withColumn("firmware_version", F.col("firmware_version").cast("string"))
        .withColumn("reject_reason", reject_reason))

    bad = (typed.filter("reject_reason IS NOT NULL")
           .select("device_id", F.col("event_time").cast("string").alias("event_time"), "temperature_c",
                   "humidity_pct", "battery_pct", "reject_reason", "_source_file", "_ingested_at")
           .withColumn("_quarantined_at", F.current_timestamp()))
    bad.write.mode("append").saveAsTable(t("silver_quarantine"))

    latest_first = Window.partitionBy("device_id", "event_ts").orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc())
    devices = session.table(t("bronze_devices")).select("device_id", "site", "device_type")
    good = (typed.filter("reject_reason IS NULL")
            .withColumn("_rn", F.row_number().over(latest_first)).filter("_rn = 1")
            .join(F.broadcast(devices), "device_id", "left")
            .withColumn("_processed_at", F.current_timestamp())
            .select(*SILVER_COLUMNS))

    (DeltaTable.forName(session, t("silver_sensor_readings")).alias("t")
        .merge(good.alias("s"), "t.device_id = s.device_id AND t.event_ts = s.event_ts")
        .whenMatchedUpdateAll(condition="s._ingested_at >= t._ingested_at")
        .whenNotMatchedInsertAll()
        .execute())

    log_run(session, "silver", "silver_sensor_readings", good.count(), message=f"run {RUN_ID} batch {batch_id}")
    log_run(session, "silver", "silver_quarantine", bad.count(), message=f"run {RUN_ID} batch {batch_id}")

# COMMAND ----------

def start_silver_stream():
    return (spark.readStream.table(t("bronze_sensor_readings"))
            .writeStream
            .foreachBatch(process_batch)
            .option("checkpointLocation", f"{CHECKPOINTS}/silver_readings")
            .trigger(availableNow=True)
            .start())


run_stream_with_schema_retry(start_silver_stream, "silver_readings")

# Row counts come from the audit log written inside process_batch. (The stream's numInputRows would
# over-count here, because each action inside foreachBatch re-reads the micro-batch.)
display(spark.sql(f"""
  SELECT table_name, SUM(rows_processed) AS rows_this_run, COUNT(*) AS micro_batches
  FROM {t('pipeline_runs')}
  WHERE task = 'silver' AND message LIKE 'run {RUN_ID} %'
  GROUP BY table_name
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Results

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'silver rows' AS metric, COUNT(*) AS value FROM {t('silver_sensor_readings')}
  UNION ALL SELECT 'quarantined rows', COUNT(*) FROM {t('silver_quarantine')}
  UNION ALL SELECT 'bronze rows', COUNT(*) FROM {t('bronze_sensor_readings')}
"""))
display(spark.table(t("silver_quarantine")).groupBy("reject_reason").count().orderBy(F.desc("count")))
