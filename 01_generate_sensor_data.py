# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Generate sensor data (the "devices")
# MAGIC
# MAGIC Simulates 25 factory sensors. Each run writes the **next hour** of readings as one JSON file into the landing volume, like devices uploading a batch.
# MAGIC
# MAGIC Realistic problems are injected on purpose so the pipeline has something to handle:
# MAGIC
# MAGIC | Problem | How often |
# MAGIC | --- | --- |
# MAGIC | Missing temperature or device id | about 1.5% of readings |
# MAGIC | Sensor fault value (999 °C) | about 0.5% |
# MAGIC | Duplicate resends | 5 per batch |
# MAGIC | Late corrections for the previous hour (same key, new value) | 3 per batch |
# MAGIC | Genuine temperature spikes (anomalies to detect) | about 1% |
# MAGIC | Schema drift: `firmware_version` field appears | from batch 4 onwards |
# MAGIC | A device that goes offline | `sensor-025` stops after batch 4 |
# MAGIC | A device with a draining battery | `sensor-007` |

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json
import math
import os
import random
from datetime import datetime, timedelta

dbutils.widgets.text("batches", "3", "Hourly batches to generate this run")
N_BATCHES = int(dbutils.widgets.get("batches"))

DEVICES = [f"sensor-{i:03d}" for i in range(1, 26)]
SITES = ["plant-north", "plant-south", "plant-east", "warehouse-west", "lab-central"]
TYPES = ["cold-storage", "assembly-line", "boiler-room", "warehouse", "clean-room"]
BASE_TEMP = {"cold-storage": 4.0, "assembly-line": 24.0, "boiler-room": 45.0, "warehouse": 18.0, "clean-room": 21.0}
START = datetime(2026, 1, 1)

os.makedirs(RAW_READINGS, exist_ok=True)
os.makedirs(RAW_DEVICES, exist_ok=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Device reference file (written once)

# COMMAND ----------

devices_file = f"{RAW_DEVICES}/devices.csv"
if not os.path.exists(devices_file):
    with open(devices_file, "w") as f:
        f.write("device_id,site,device_type,install_date\n")
        for i, dev in enumerate(DEVICES):
            f.write(f"{dev},{SITES[i % 5]},{TYPES[i % 5]},2025-{(i % 12) + 1:02d}-15\n")
    print(f"Wrote {devices_file}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Hourly reading batches

# COMMAND ----------

def reading(rnd, b, d_idx, dev, ts):
    dtype = TYPES[d_idx % 5]
    minutes = b * 60 + ts.minute
    temp = BASE_TEMP[dtype] + 2.5 * math.sin(minutes / 240 + d_idx) + rnd.gauss(0, 0.5)
    if rnd.random() < 0.01:
        temp += rnd.choice([12, -12])                         # genuine spike
    battery = 30 - b * 2 if dev == "sensor-007" else 100 - b * 0.5 - d_idx
    rec = {
        "device_id": dev,
        "event_time": ts.strftime("%Y-%m-%dT%H:%M:%S"),
        "temperature_c": round(temp, 2),
        "humidity_pct": round(min(100, max(0, 50 + rnd.gauss(0, 8))), 1),
        "pressure_hpa": round(1013 + rnd.gauss(0, 4), 1),
        "battery_pct": round(max(1.0, battery), 1),
    }
    if b >= 3:
        rec["firmware_version"] = "2.1.0"                     # schema drift
    r = rnd.random()
    if r < 0.01:
        rec["temperature_c"] = None
    elif r < 0.015:
        rec["temperature_c"] = 999.0                          # sensor fault
    elif r < 0.02:
        rec["device_id"] = None
    return rec


existing = sorted(f for f in os.listdir(RAW_READINGS) if f.endswith(".json"))
first = len(existing)

for b in range(first, first + N_BATCHES):
    rnd = random.Random(b)
    hour_start = START + timedelta(hours=b)
    records = []
    for d_idx, dev in enumerate(DEVICES):
        if dev == "sensor-025" and b >= 4:
            continue                                          # device went offline
        for minute in range(0, 60, 5):                        # one reading every 5 minutes
            records.append(reading(rnd, b, d_idx, dev, hour_start + timedelta(minutes=minute)))
    records += rnd.sample(records, 5)                         # duplicate resends
    if b > 0:                                                 # late corrections for last hour
        for dev in rnd.sample(DEVICES[:20], 3):
            late = reading(rnd, b - 1, DEVICES.index(dev), dev, hour_start - timedelta(minutes=30))
            late["temperature_c"] = round((late["temperature_c"] or 20) + 0.7, 2)
            records.append(late)
    rnd.shuffle(records)

    path = f"{RAW_READINGS}/readings_batch_{b:04d}.json"
    with open(path, "w") as f:
        f.write("\n".join(json.dumps(r) for r in records))
    print(f"Batch {b}: {len(records)} readings for {hour_start:%Y-%m-%d %H:00} -> {os.path.basename(path)}")

print(f"Landing folder now holds {first + N_BATCHES} batch files")
