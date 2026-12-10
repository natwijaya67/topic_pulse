# Databricks notebook source
CATALOG = "workspace"
SCHEMA = "topic_pulse"
TABLE = f"{CATALOG}.{SCHEMA}.bronze_events"

EVENTS_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw/events/"
CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/raw/_checkpoints/bronze_events"

# COMMAND ----------

# imports
from pyspark.sql.types import (
    ArrayType, LongType, StringType, StructField, StructType,
)
from pyspark.sql import functions as F

# COMMAND ----------

# Columns in the collector's Parquet files
FILE_SCHEMA = StructType([
    StructField("time_us", LongType()),
    StructField("did", StringType()),
    StructField("kind", StringType()),
    StructField("operation", StringType()),
    StructField("rkey", StringType()),
    StructField("raw", StringType()),
])

def S(*fields):
    """Shorthand: a struct of string fields, or of (name, type) pairs."""
    return StructType([
        StructField(f, StringType()) if isinstance(f, str) else StructField(f[0], f[1])
        for f in fields
    ])

# Only the parts of a Jetstream event the project uses. Anything not listed is ignored,
# and anything missing (e.g. `record` on a delete) simply comes back as null.
RECORD = S(
    "text",
    "createdAt",
    ("langs", ArrayType(StringType())),
    ("tags", ArrayType(StringType())),
    ("reply", S(("parent", S("uri")), ("root", S("uri")))),
    ("embed", S(
        "$type",
        ("external", S("uri", "title", "description")),
        # quote post: embed.record.uri; quote post with media: embed.record.record.uri
        ("record", S("uri", ("record", S("uri")))),
    )),
    ("labels", S(("values", ArrayType(S("val"))))),
    ("facets", ArrayType(S(("features", ArrayType(S("$type", "tag")))))),
)
EVENT_SCHEMA = S(("commit", S("operation", "collection", "rkey", ("record", RECORD))))

# COMMAND ----------

raw_stream = (
    spark.readStream
         .format("cloudFiles")
         .option("cloudFiles.format", "parquet")
         .schema(FILE_SCHEMA)
         .load(EVENTS_PATH)
         .select("*", "_metadata.file_path")  
)

# COMMAND ----------

def parse_events(df):
    e = F.from_json("raw", EVENT_SCHEMA)
    rec = e["commit"]["record"]
    embed = rec["embed"]

    facet_tags = F.flatten(F.transform(
        F.coalesce(rec["facets"], F.array()),
        lambda f: F.transform(
            F.filter(F.coalesce(f["features"], F.array()),
                     lambda x: x["$type"] == "app.bsky.richtext.facet#tag"),
            lambda x: x["tag"],
        ),
    ))
    all_tags = F.array_distinct(F.transform(
        F.concat(facet_tags, F.coalesce(rec["tags"], F.array().cast("array<string>"))),
        lambda t: F.lower(t),
    ))

    return df.select(
        # keys and timing
        "did",
        "rkey",
        "kind",
        "operation",
        "time_us",
        F.timestamp_micros("time_us").alias("event_ts"),
        F.to_date(F.timestamp_micros("time_us")).alias("event_date"),
        F.try_to_timestamp(rec["createdAt"]).alias("created_at"),
        # content
        rec["text"].alias("text"),
        rec["langs"].alias("langs"),
        all_tags.alias("tags"),
        # structure
        rec["reply"]["parent"]["uri"].alias("reply_parent_uri"),
        rec["reply"]["root"]["uri"].alias("reply_root_uri"),
        embed["$type"].alias("embed_type"),
        embed["external"]["uri"].alias("link_url"),
        embed["external"]["title"].alias("link_title"),
        embed["external"]["description"].alias("link_description"),
        F.coalesce(embed["record"]["uri"], embed["record"]["record"]["uri"]).alias("quote_uri"),
        F.transform(rec["labels"]["values"], lambda v: v["val"]).alias("self_labels"),
        # lineage
        "raw",
        F.col("file_path").alias("source_file"),
        F.current_timestamp().alias("ingested_at"),
    )

# COMMAND ----------

bronze_stream = parse_events(raw_stream)

# COMMAND ----------

before = spark.table(TABLE).count() if spark.catalog.tableExists(TABLE) else 0

query = (
    bronze_stream.writeStream
        .format("delta")
        .option("checkpointLocation", CHECKPOINT)
        .partitionBy("event_date")
        .trigger(availableNow=True)
        .toTable(TABLE)
)
query.awaitTermination()

after = spark.table(TABLE).count()
print(f"loaded {after - before:,} new rows this run ({after:,} total)")

# COMMAND ----------

bronze = spark.table(TABLE)

display(bronze.groupBy("kind", "operation").count().orderBy(F.desc("count")))

# How complete is each column on new posts?
posts = bronze.where("operation = 'create'")
display(posts.select(
    F.count("*").alias("posts"),
    *[F.round(F.avg(F.col(c).isNotNull().cast("int")) * 100, 1).alias(f"pct_{c}")
      for c in ["text", "langs", "created_at", "reply_parent_uri", "embed_type",
                "link_url", "quote_uri", "self_labels"]],
    F.round(F.avg((F.size("tags") > 0).cast("int")) * 100, 1).alias("pct_has_tags"),
))

display(posts.select("event_ts", "langs", "tags", "embed_type", "link_title", "text").limit(20))

# COMMAND ----------

