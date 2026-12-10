# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "topic_pulse"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_events"
SILVER_POSTS_TABLE = f"{CATALOG}.{SCHEMA}.silver_posts"
DELETED_TABLE = f"{CATALOG}.{SCHEMA}.deleted_posts"

# COMMAND ----------

silver = spark.table(SILVER_POSTS_TABLE)
bronze = spark.table(BRONZE_TABLE)

# 1. Uniqueness: these two numbers must match
print("rows:", silver.count(), "| distinct posts:", silver.select("did", "rkey").distinct().count())

# 2. Deleted posts are absent: must be 0
deleted = spark.table(DELETED_TABLE).select("did", "rkey")
print("deleted posts still in silver:", silver.join(deleted, ["did", "rkey"], "inner").count())

# 3. Silver vs Bronze English creates per day: silver should be a bit lower
bronze_en = (bronze.where("operation = 'create' AND array_contains(langs, 'en')")
                   .select("did", "rkey", "event_date").distinct()
                   .groupBy("event_date").agg(F.count("*").alias("bronze_en_creates")))
silver_daily = silver.groupBy("event_date").agg(F.count("*").alias("silver_posts"))
display(bronze_en.join(silver_daily, "event_date", "left")
                 .withColumn("kept_pct", F.round(F.col("silver_posts") / F.col("bronze_en_creates") * 100, 1))
                 .orderBy("event_date"))

# 4. Reply share
display(silver.groupBy("is_reply").count()
              .withColumn("pct", F.round(F.col("count") / F.sum("count").over(__import__("pyspark.sql.window", fromlist=["Window"]).Window.partitionBy()) * 100, 1)))

# COMMAND ----------

