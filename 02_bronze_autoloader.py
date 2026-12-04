# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: Auto Loader ingestion
# MAGIC
# MAGIC * **Auto Loader** (`cloudFiles`) picks up only JSON files it has not seen before; its checkpoint makes re-runs safe.
# MAGIC * `availableNow` processes everything new and then stops, so it runs as a scheduled batch job on serverless compute.
# MAGIC * `addNewColumns` schema evolution: when `firmware_version` first appears, the stream records the new column, stops, and is restarted automatically by `run_stream_with_schema_retry`.
# MAGIC * Each row keeps its source file and load time for lineage.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sensor readings (streaming, incremental)

# COMMAND ----------

def start_readings_stream():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/bronze_readings/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(RAW_READINGS)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_readings")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(t("bronze_sensor_readings"))
    )


rows = run_stream_with_schema_retry(start_readings_stream, "bronze_readings")
log_run(spark, "bronze", "bronze_sensor_readings", rows)
print(f"Ingested {rows} new readings")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Device reference data (small, reloaded in full)

# COMMAND ----------

devices = (spark.read.option("header", "true").option("inferSchema", "true").csv(RAW_DEVICES)
           .withColumn("_ingested_at", F.current_timestamp()))
devices.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t("bronze_devices"))
log_run(spark, "bronze", "bronze_devices", devices.count())

# COMMAND ----------

display(spark.sql(f"""
  SELECT _source_file, COUNT(*) AS readings, MAX(_ingested_at) AS loaded_at
  FROM {t('bronze_sensor_readings')}
  GROUP BY _source_file ORDER BY _source_file
"""))
