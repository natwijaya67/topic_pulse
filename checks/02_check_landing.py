# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
events_path = "/Volumes/workspace/topic_pulse/raw/events/"
runs_path = "/Volumes/workspace/topic_pulse/raw/_runs/"

events = spark.read.parquet(events_path)
print("events:", events.count())
display(
    events.groupBy("kind", "operation").count().orderBy("count", ascending=False)
)

# COMMAND ----------

# One row per collector run: did it catch up, how many events, how long it took.
runs = spark.read.option("multiLine", True).json(runs_path)
display(
    runs.select("run_start_us", "start_cursor_us", "end_cursor_us", "events", "caught_up", "seconds", "reconnects")
        .orderBy("run_start_us", ascending=False)
)

# COMMAND ----------

# Peek at a few raw posts.
from pyspark.sql import functions as F

posts = (
    events.where("operation = 'create'")
          .select(
              F.from_unixtime(F.col("time_us") / 1_000_000).alias("seen_at"),
              F.get_json_object("raw", "$.commit.record.text").alias("text"),
              F.get_json_object("raw", "$.commit.record.langs").alias("langs"),
          )
)
display(posts.limit(20))

# COMMAND ----------

files = dbutils.fs.ls("/Volumes/workspace/topic_pulse/raw/events/")
gb = sum(f.size for f in files) / 1e9
print(f"{len(files)} files, {gb:.2f} GB so far")

# COMMAND ----------

ev = spark.read.parquet("/Volumes/workspace/topic_pulse/raw/events/")
display(ev.groupBy("operation").count())
display(ev.where("operation = 'create'")
            .select(F.get_json_object("raw", "$.commit.record.langs[0]").alias("lang"))
            .groupBy("lang").count().orderBy(F.desc("count")).limit(10))

# COMMAND ----------

