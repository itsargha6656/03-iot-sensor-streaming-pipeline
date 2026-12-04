# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Visualize sensors, anomalies and pipeline health

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt
from pyspark.sql import functions as F

anomalies = spark.table(t("gold_temperature_anomalies")).toPandas()
health = spark.table(t("gold_device_health")).toPandas()
dq = spark.table(t("gold_data_quality")).toPandas()
runs = spark.table(t("pipeline_runs")).filter("table_name IN ('bronze_sensor_readings', 'silver_sensor_readings')").toPandas()

# show the three devices with the most anomalies (or the first three devices)
top_devices = (anomalies["device_id"].value_counts().index[:3].tolist()
               or [r.device_id for r in spark.table(t("gold_device_health")).orderBy("device_id").limit(3).collect()])
readings = (spark.table(t("silver_sensor_readings"))
            .filter(F.col("device_id").isin(top_devices))
            .select("device_id", "event_ts", "temperature_c").orderBy("event_ts").toPandas())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Temperature with detected anomalies

# COMMAND ----------

fig, axes = plt.subplots(len(top_devices), 1, figsize=(11, 2.6 * len(top_devices)), sharex=True, squeeze=False)
for ax, dev in zip(axes[:, 0], top_devices):
    r = readings[readings["device_id"] == dev]
    a = anomalies[anomalies["device_id"] == dev]
    ax.plot(r["event_ts"], r["temperature_c"], color="#1f4e8c", linewidth=1)
    ax.scatter(a["event_ts"], a["temperature_c"], color="#d1495b", zorder=3, label="anomaly (|z| > 3)")
    ax.set_title(dev, loc="left", fontsize=10)
    ax.set_ylabel("°C")
    ax.spines[["top", "right"]].set_visible(False)
axes[0, 0].legend(frameon=False, loc="upper right")
fig.suptitle("Sensor temperature and detected anomalies", x=0.01, ha="left")
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fleet status

# COMMAND ----------

status_colors = {"HEALTHY": "#6aa84f", "CHECK SENSOR": "#e0a03c", "LOW BATTERY": "#e08a3c", "OFFLINE": "#d1495b"}
counts = health["status"].value_counts()
fig, ax = plt.subplots(figsize=(7, 3.2))
ax.barh(counts.index, counts.values, color=[status_colors.get(s, "#999999") for s in counts.index])
for i, v in enumerate(counts.values):
    ax.text(v + 0.2, i, str(v), va="center")
ax.set_title("Devices by status")
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()

display(spark.table(t("gold_device_health")).filter("status <> 'HEALTHY'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data quality: why readings were rejected

# COMMAND ----------

rejected = dq[dq["outcome"] == "rejected"].sort_values("readings")
accepted = int(dq.loc[dq["outcome"] == "accepted", "readings"].sum())
fig, ax = plt.subplots(figsize=(8, 3.2))
ax.barh(rejected["reason"], rejected["readings"], color="#d1495b")
ax.set_title(f"Rejected readings by reason ({accepted:,} accepted)")
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pipeline runs (from the audit log)

# COMMAND ----------

runs = runs.sort_values("logged_at").reset_index(drop=True)
colors = {"bronze_sensor_readings": "#9ab3d5", "silver_sensor_readings": "#1f4e8c"}
fig, ax = plt.subplots(figsize=(10, 3.5))
ax.bar(runs.index, runs["rows_processed"], color=[colors[n] for n in runs["table_name"]])
ax.set_xticks(runs.index, [ts.strftime("%H:%M:%S") for ts in runs["logged_at"]], rotation=45, ha="right")
ax.set_title("Rows written per task run (light = bronze, dark = silver)")
ax.set_xlabel("Logged at")
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
plt.show()
