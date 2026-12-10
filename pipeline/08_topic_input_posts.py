# Databricks notebook source
from pyspark.sql import functions as F, Window

# COMMAND ----------

SILVER_TABLE = "workspace.topic_pulse.silver_posts"
BOT_TABLE = "workspace.topic_pulse.bot_accounts"

# COMMAND ----------

silver = spark.table(SILVER_TABLE)
bot_table = spark.table(BOT_TABLE)

# COMMAND ----------

SENSITIVE_TAGS = ["nsfw"]

topic_input_posts = (silver
                     .where("NOT is_reply")
                     .join(bot_table, "did", "left_anti")
                     .where(~F.arrays_overlap("tags", F.array(*[F.lit(t) for t in SENSITIVE_TAGS])))
                     .withColumn("clean", F.trim(F.regexp_replace("text", r"https?://\S+|www\.\S+|\S+\.\S+/\S*|@\S+", "")))
                     .where(F.length("clean") >= 20)
                     .withColumn("latin_share", F.try_divide(
                        F.length(F.regexp_replace("clean", r"[^\p{IsLatin}]", "")),
                        F.length(F.regexp_replace("clean", r"[^\p{L}]", ""))))
                     .where("latin_share >= 0.5")        
)

# COMMAND ----------

TOPIC_INPUT_TABLE = "workspace.topic_pulse.topic_input_posts"

(topic_input_posts
    .withColumn("embed_text", F.concat_ws(" — ", "clean", "link_title", "link_description"))
    .select("did", "rkey", "post_uri", "post_url", "event_ts", "event_date", "hour",
            "text", "clean", "embed_text", "tags", "embed_type",
            "link_url", "link_title", "link_description", "quote_uri")
    .write.mode("overwrite").option("overwriteSchema", "true")
    .partitionBy("event_date")
    .saveAsTable(TOPIC_INPUT_TABLE))

# Clustering set size per day
display(spark.table(TOPIC_INPUT_TABLE).groupBy("event_date").count().orderBy("event_date"))

# COMMAND ----------

