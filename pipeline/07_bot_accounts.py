# Databricks notebook source
from pyspark.sql import functions as F, Window

# COMMAND ----------

SILVER_TABLE = "workspace.topic_pulse.silver_posts"
BOT_TABLE = "workspace.topic_pulse.bot_accounts"

# COMMAND ----------

silver = spark.table(SILVER_TABLE)

# COMMAND ----------

# Per-account stats
acct = (silver.groupBy("did").agg(
        F.count("*").alias("posts"),
        F.countDistinct("event_date").alias("active_days"),
        F.countDistinct("hour").alias("active_hours"),
        F.round(F.countDistinct("text") / F.count("*") * 100, 1).alias("pct_unique_text"))
    .withColumn("posts_per_day", F.round(F.col("posts") / F.col("active_days"), 1)))

# COMMAND ----------

acct.show(10)

# COMMAND ----------

# Posting regularity, only for accounts busy enough to be bots
busy = acct.where("posts_per_day >= 100").select("did")
gaps = (silver.join(busy, "did")
    .withColumn("gap_s", F.col("event_ts").cast("long")
                - F.lag(F.col("event_ts").cast("long")).over(Window.partitionBy("did").orderBy("event_ts")))
    .groupBy("did").agg(F.round(F.try_divide(F.stddev("gap_s"), F.avg("gap_s")), 2).alias("gap_cv")))

# COMMAND ----------

acct = acct.join(gaps, "did", "left")

# COMMAND ----------

# Rule 4: accounts posting heavily to domains or hashtags that only a few accounts use
links = (silver.where("link_url IS NOT NULL")
    .withColumn("domain", F.regexp_replace(F.lower(F.expr("try_parse_url(link_url, 'HOST')")), r"^www\.", ""))
    .where("domain IS NOT NULL")
    .select("did", F.col("domain").alias("key")))
hashtags = silver.select("did", F.explode("tags").alias("key"))

def concentrated(df, min_posts=500, min_posts_per_account=50, min_account_posts=20):
    keys = (df.groupBy("key")
        .agg(F.count("*").alias("posts"), F.countDistinct("did").alias("accounts"))
        .where((F.col("posts") >= min_posts) & (F.col("posts") / F.col("accounts") >= min_posts_per_account))
        .select("key"))
    return (df.join(keys, "key").groupBy("did").count()
              .where(F.col("count") >= min_account_posts).select("did"))

concentration_bots = concentrated(links).union(concentrated(hashtags)).distinct() \
                                       .withColumn("rule_concentration", F.lit(True))

# COMMAND ----------

# Rule 5: the same exact text posted many times by one account
same_text_bots = (silver.groupBy("did", "text").count()
    .where("count >= 50").select("did").distinct()
    .withColumn("rule_same_text", F.lit(True)))

# COMMAND ----------

# Saving all the accounts following "bot" rules into bot tables
bots = (acct
    .join(concentration_bots, "did", "left")
    .join(same_text_bots, "did", "left")
    .withColumn("rule_clockwork", (F.col("active_hours") >= 23) & (F.col("gap_cv") < 0.5) & (F.col("posts_per_day") >= 100))
    .withColumn("rule_repetitive", (F.col("posts_per_day") >= 100) & (F.col("pct_unique_text") < 30))
    .withColumn("rule_extreme", F.col("posts_per_day") >= 500)
    .fillna(False, subset=["rule_clockwork", "rule_repetitive", "rule_extreme", "rule_concentration", "rule_same_text"])
    .where("rule_clockwork OR rule_repetitive OR rule_extreme OR rule_concentration OR rule_same_text")
    .select("did", "posts", "posts_per_day", "active_hours", "pct_unique_text", "gap_cv",
            "rule_clockwork", "rule_repetitive", "rule_extreme", "rule_concentration", "rule_same_text",
            F.current_timestamp().alias("flagged_at")))

bots.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(BOT_TABLE)

# COMMAND ----------

bot_table = spark.table(BOT_TABLE)
total_posts = silver.count()
rules = ["rule_clockwork", "rule_repetitive", "rule_extreme", "rule_concentration", "rule_same_text"]

display(bot_table.agg(
    F.count("*").alias("bot_accounts"),
    *[F.sum(F.col(r).cast("int")).alias(r) for r in rules],
    F.round(F.sum("posts") / total_posts * 100, 2).alias("pct_of_all_posts"),
))

# COMMAND ----------

