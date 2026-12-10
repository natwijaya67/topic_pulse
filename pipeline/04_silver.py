# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "topic_pulse"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_events"
SILVER_POSTS_TABLE = f"{CATALOG}.{SCHEMA}.silver_posts"
DELETED_TABLE = f"{CATALOG}.{SCHEMA}.deleted_posts"

CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/raw/_checkpoints/silver_post"
SENSITIVE_LABELS = ["porn", "sexual", "nudity", "graphic-media"]

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_POSTS_TABLE} (
    did STRING,
    rkey STRING,
    post_uri STRING,
    post_url STRING,
    event_ts TIMESTAMP,
    event_date DATE,
    hour INT,
    created_at TIMESTAMP,
    text STRING,
    text_len INT,
    langs ARRAY<STRING>,
    tags ARRAY<STRING>,
    is_reply BOOLEAN,
    reply_parent_uri STRING,
    reply_root_uri STRING,
    embed_type STRING,
    link_url STRING,
    link_title STRING,
    link_description STRING,
    quote_uri STRING,
    ingested_at TIMESTAMP
)
USING DELTA
PARTITIONED BY (event_date)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DELETED_TABLE} (
    did STRING,
    rkey STRING,
    event_ts TIMESTAMP,
    ingested_at TIMESTAMP
)
USING DELTA
""")

# COMMAND ----------

bronze_stream = spark.readStream.option("skipChangeCommits", "true").table(BRONZE_TABLE)

# COMMAND ----------

def process_batch(batch_df, batch_id):
    creates = batch_df.where("operation = 'create' AND array_contains(langs, 'en')")
    creates = creates.where("text IS NOT NULL AND TRIM(text) <> ''")
    deletes = batch_df.where("operation = 'delete'")
    creates_dedupe = creates.dropDuplicates(['did', 'rkey'])
    deletes_dedupe = deletes.dropDuplicates(['did', 'rkey'])

    creates_dedupe = (
    creates_dedupe
        .withColumn("post_uri", F.concat(F.lit("at://"), F.col("did"), F.lit("/app.bsky.feed.post/"), F.col("rkey")))
        .withColumn("post_url", F.concat(F.lit("https://bsky.app/profile/"), F.col("did"), F.lit("/post/"), F.col("rkey")))
        .withColumn("is_reply", F.col("reply_parent_uri").isNotNull())
        .withColumn("text_len", F.length(F.trim("text")))
        .withColumn("hour", F.hour("event_ts"))
    )
    creates_dedupe = creates_dedupe.where(
    F.col("self_labels").isNull()
    | ~F.arrays_overlap("self_labels", F.array(*[F.lit(l) for l in SENSITIVE_LABELS]))
    )   
    creates_dedupe = creates_dedupe.select(
        # keys
        "did",
        "rkey",
        "post_uri",
        "post_url",
        # time
        "event_ts",
        "event_date",
        "hour",
        "created_at",
        # content
        "text",
        "text_len",
        "langs",
        "tags",
        # structure
        "is_reply",
        "reply_parent_uri",
        "reply_root_uri",
        "embed_type",
        "link_url",
        "link_title",
        "link_description",
        "quote_uri",
        # lineage
        "ingested_at",
    )

    deletes_dedupe = deletes_dedupe.select(
        # keys
        "did",
        "rkey",
        # time
        "event_ts",
        # lineage
        "ingested_at",
    )

    deleted = DeltaTable.forName(batch_df.sparkSession, DELETED_TABLE)

    deleted.alias("t").merge(
        deletes_dedupe.alias("s"),
        "t.did = s.did AND t.rkey = s.rkey",
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

    deleted_df = batch_df.sparkSession.table(DELETED_TABLE).select("did", "rkey")

    creates_dedupe = creates_dedupe.join(deleted_df, on=["did", "rkey"], how="left_anti")

    silver = DeltaTable.forName(batch_df.sparkSession, SILVER_POSTS_TABLE)

    silver.alias("t").merge(
        creates_dedupe.alias("s"),
        "t.did = s.did AND t.rkey = s.rkey",
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    
    silver.alias("t").merge(
        deletes_dedupe.alias("s"),
        "t.did = s.did AND t.rkey = s.rkey",
    ).whenMatchedDelete().execute()
    

# COMMAND ----------

(bronze_stream.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
    .awaitTermination())