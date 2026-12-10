# Databricks notebook source
from datetime import datetime, timedelta, timezone

MARKER = "/Volumes/workspace/topic_pulse/raw/_state/retention_last.txt"
today = datetime.now(timezone.utc).date().isoformat()

try:
    last = dbutils.fs.head(MARKER).strip()
except Exception:
    last = ""

if last == today:
    dbutils.notebook.exit(f"retention already ran today ({today})")

# COMMAND ----------

SCHEMA = "workspace.topic_pulse"
RETENTION_DAYS = 31
RAW_DIRS = [
    "/Volumes/workspace/topic_pulse/raw/events/",
    "/Volumes/workspace/topic_pulse/raw/_runs/",
]

# COMMAND ----------

deletes = {
    "bronze_events": f"event_date < date_sub(current_date(), {RETENTION_DAYS})",
    "silver_posts": f"event_date < date_sub(current_date(), {RETENTION_DAYS})",
    "deleted_posts": f"event_ts < current_timestamp() - INTERVAL {RETENTION_DAYS} DAYS",
    "gold_run_status": f"run_ts < current_timestamp() - INTERVAL {RETENTION_DAYS} DAYS",
}

for table, pred in deletes.items():
    m = spark.sql(f"DELETE FROM {SCHEMA}.{table} WHERE {pred}").first()
    print(f"{table}: deleted {m['num_affected_rows'] if m else 0:,} rows")

# COMMAND ----------

cutoff_ms = (datetime.now(timezone.utc) - timedelta(days=RETENTION_DAYS)).timestamp() * 1000

for d in RAW_DIRS:
    old = [f for f in dbutils.fs.ls(d) if not f.isDir() and f.modificationTime < cutoff_ms]
    for f in old:
        dbutils.fs.rm(f.path)
    print(f"{d}: removed {len(old):,} files")

# COMMAND ----------

for table in ["bronze_events", "silver_posts", "deleted_posts"]:
    spark.sql(f"VACUUM {SCHEMA}.{table}")

# COMMAND ----------

dbutils.fs.put(MARKER, today, overwrite=True)