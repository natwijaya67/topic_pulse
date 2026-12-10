# Databricks notebook source
from pyspark.sql import functions as F, Window
from langdetect import DetectorFactory, detect_langs
import pandas as pd

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "topic_pulse"
SILVER_POSTS_TABLE = f"{CATALOG}.{SCHEMA}.silver_posts"
DELETED_TABLE = f"{CATALOG}.{SCHEMA}.deleted_posts"

# COMMAND ----------

silver = spark.table(SILVER_POSTS_TABLE)

# COMMAND ----------

silver.show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ### EDA

# COMMAND ----------

# MAGIC %md
# MAGIC #### Volume

# COMMAND ----------

display(silver.groupBy("hour")
        .withColumn("ts_local", F.from_utc_timestamp("event_ts", "America/Chicago")
        .agg(F.count("*").alias("volume_per_hour"))
        )

# COMMAND ----------

(silver
    .withColumn("is_weekend", F.when(F.dayofweek("event_date").isin(1, 7), "weekend").otherwise("weekday"))
    .groupBy("is_weekend", "hour")
    .agg(F.count("*").alias("posts"), F.countDistinct("event_date").alias("days"))
    .withColumn("avg_posts_per_day", F.round(F.col("posts") / F.col("days")))
    .orderBy("is_weekend", "hour")
    .display())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Text Lengths

# COMMAND ----------

display(
    silver.groupBy("is_reply").agg(
        F.expr("percentile_approx(text_len, array(0.05, 0.25, 0.5, 0.75, 0.95))").alias("p05_p25_p50_p75_p95"),
        F.round(F.avg((F.col("text_len") < 20).cast("int")) * 100, 1).alias("pct_under_20"),
        F.round(F.avg((F.col("text_len") >= 290).cast("int")) * 100, 1).alias("pct_290_plus"),
    )
)

# COMMAND ----------

display(
    silver.where("NOT is_reply AND text_len < 20")
          .orderBy(F.rand(seed=42))
          .select("text_len", "text", "embed_type", "link_title", "tags")
          .limit(30)
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Heavy Posters

# COMMAND ----------

days = silver.select("event_date").distinct().count()

# COMMAND ----------

acct = (silver.groupBy("did").agg(
    F.count("*").alias("posts"),
    F.countDistinct("event_date").alias("active_days"),
    F.countDistinct("hour").alias("active_hours"),                 # out of 24
    F.round(F.avg(F.col("is_reply").cast("int")) * 100, 1).alias("pct_replies"),
    F.round(F.countDistinct("text") / F.count("*") * 100, 1).alias("pct_unique_text"),
    F.round(F.avg(F.col("link_url").isNotNull().cast("int")) * 100, 1).alias("pct_links"),
).withColumn("posts_per_day", F.round(F.col("posts") / F.col("active_days"), 1)))

# COMMAND ----------

# 1. How skewed is posting? Share of all posts from the top 1% of accounts
display(acct.select(
    F.count("*").alias("accounts"),
    F.expr("percentile_approx(posts_per_day, array(0.5, 0.9, 0.99, 0.999))").alias("ppd_p50_p90_p99_p999"),
))

# COMMAND ----------

# 2. The heaviest accounts, with bot signals side by side
display(acct.orderBy(F.desc("posts_per_day")).limit(50))

# COMMAND ----------

# 3. Regularity: bots post at near-constant intervals; humans don't
gaps = (silver.join(acct.orderBy(F.desc("posts")).limit(200).select("did"), "did")
    .withColumn("gap_s", F.col("event_ts").cast("long")
                - F.lag(F.col("event_ts").cast("long")).over(Window.partitionBy("did").orderBy("event_ts")))
    .groupBy("did").agg(
        F.round(F.expr("percentile_approx(gap_s, 0.5)"), 0).alias("median_gap_s"),
        F.round(F.stddev("gap_s") / F.avg("gap_s"), 2).alias("gap_cv"),   # low = clockwork
    ))
display(acct.join(gaps, "did").orderBy("gap_cv").limit(50))

# COMMAND ----------

# Only accounts busy enough to possibly be bots (keeps the gap calculation cheap)
busy = acct.where("posts_per_day >= 100").select("did")

gaps_all = (silver.join(busy, "did")
    .withColumn("gap_s", F.col("event_ts").cast("long")
                - F.lag(F.col("event_ts").cast("long")).over(Window.partitionBy("did").orderBy("event_ts")))
    .groupBy("did").agg(
        F.expr("percentile_approx(gap_s, 0.5)").alias("median_gap_s"),
        F.round(F.try_divide(F.stddev("gap_s"), F.avg("gap_s")), 2).alias("gap_cv"),
    ))

rules = (acct.join(gaps_all, "did", "left")
    .withColumn("rule_clockwork",  (F.col("active_hours") >= 23) & (F.col("gap_cv") < 0.5) & (F.col("posts_per_day") >= 100))
    .withColumn("rule_repetitive", (F.col("posts_per_day") >= 50) & (F.col("pct_unique_text") < 30))
    .withColumn("rule_extreme",    F.col("posts_per_day") >= 500)
    .withColumn("is_bot", F.coalesce(F.col("rule_clockwork"), F.lit(False))
                          | F.coalesce(F.col("rule_repetitive"), F.lit(False))
                          | F.coalesce(F.col("rule_extreme"), F.lit(False))))

# COMMAND ----------

total_posts = silver.count()

# COMMAND ----------

display(rules.agg(
    F.sum(F.col("is_bot").cast("int")).alias("bot_accounts"),
    F.sum(F.col("rule_clockwork").cast("int")).alias("clockwork"),
    F.sum(F.col("rule_repetitive").cast("int")).alias("repetitive"),
    F.sum(F.col("rule_extreme").cast("int")).alias("extreme"),
    F.round(F.sum(F.when(F.col("is_bot"), F.col("posts"))) / total_posts * 100, 2).alias("pct_of_all_posts"),
))

# COMMAND ----------

display(rules.where("is_bot AND rule_extreme").orderBy(F.desc("posts_per_day"))
             .select("did", "posts_per_day", "active_hours", "pct_unique_text", "pct_links",
                     "median_gap_s", "gap_cv", "rule_clockwork", "rule_repetitive", "rule_extreme"))

# COMMAND ----------

display(silver.join(rules, "did", "left")
        .where("is_bot AND rule_extreme").orderBy(F.desc("posts_per_day"))
        .groupBy("did")
        .agg(F.first("post_url").alias("test_url"))
        .select("did", "test_url")
)

# COMMAND ----------

# Saving rules for bots
rules.where("is_bot").select("did", "posts_per_day", "rule_clockwork", "rule_repetitive", "rule_extreme") \
     .write.mode("overwrite").saveAsTable("workspace.topic_pulse.bot_accounts")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Embeddings

# COMMAND ----------

bots = spark.table("workspace.topic_pulse.bot_accounts").select("did")
originals = silver.where("NOT is_reply").join(bots, "did", "left_anti")

# COMMAND ----------

display(
    originals
        .withColumn("embed", F.coalesce(F.regexp_extract("embed_type", r"app\.bsky\.embed\.(\w+)", 1), F.lit("")))
        .withColumn("embed", F.when(F.col("embed") == "", "none").otherwise(F.col("embed")))
        .groupBy("embed")
        .agg(F.count("*").alias("posts"), F.round(F.avg("text_len"), 1).alias("avg_text_len"))
        .withColumn("pct", F.round(F.col("posts") / F.sum("posts").over(Window.partitionBy()) * 100, 1))
        .orderBy(F.desc("posts"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### What original posts carry (bots excluded)
# MAGIC
# MAGIC - **32% plain text** — the rest attach images, links, quotes or video.
# MAGIC - **20% share a link card** — a free headline for many news stories.
# MAGIC - **22% are quote posts** — the shortest posts (~88 characters), mostly reactions; counted toward the quoted post's story.
# MAGIC - **26% carry images or video** — some meaning lives in media that text models can't see.

# COMMAND ----------

# MAGIC %md
# MAGIC #### Link domains

# COMMAND ----------

total = originals.count()

# COMMAND ----------

links = (originals.where("link_url IS NOT NULL")
    .withColumn("domain", F.regexp_replace(F.lower(F.expr("try_parse_url(link_url, 'HOST')")), r"^www\.", ""))
    .where("domain IS NOT NULL"))

print(f"originals with a link card: {links.count() / total * 100:.1f}%")
display(links.groupBy("domain")
             .agg(F.count("*").alias("posts"), F.countDistinct("did").alias("accounts"))
             .orderBy(F.desc("posts")).limit(20))


# COMMAND ----------

# MAGIC %md
# MAGIC #### What links mean
# MAGIC
# MAGIC - **Video beats news** — YouTube (youtube.com + youtu.be) ~133k posts, ~10× the top news site; Twitch, Spotify, Substack also rank high.
# MAGIC - **static.klipy.com (~37k) is likely GIFs** — treat as media, not articles.
# MAGIC - **Spam the bot rules missed** — promobit.com.br: 2,913 posts from 1 account; dlaf.jp: 17,726 posts from 84 accounts.
# MAGIC - **News is spread out** — NYT, Guardian, AP, BBC: a few thousand posts each, from thousands of accounts.
# MAGIC - **Cross-posting is common** — X, Threads, Instagram, Facebook, TikTok links all appear.

# COMMAND ----------

# MAGIC %md
# MAGIC #### Hashtags

# COMMAND ----------

print(f"originals with any hashtag: {originals.where('size(tags) > 0').count() / total * 100:.1f}%")
display(originals.select("did", F.explode("tags").alias("tag"))
                 .groupBy("tag")
                 .agg(F.count("*").alias("posts"), F.countDistinct("did").alias("accounts"))
                 .orderBy(F.desc("posts")).limit(30))

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Hashtags (originals, bots excluded)
# MAGIC
# MAGIC - **#halloween is #1** (~21k posts, ~14k accounts) — the collection window caught a real event.
# MAGIC - **#dlsite: 19,795 posts from 84 accounts** — the same spam network as dlaf.jp.
# MAGIC - **#nsfw is common** (~10.9k posts) despite the self-label filter — add a hashtag check to the sensitive filter.
# MAGIC - **Art communities dominate** — #art, #photography, #oc, #furry, #digitalart.
# MAGIC - **"-sky" tags mark communities** — #musicsky, #booksky; useful for naming topics.
# MAGIC - **#nowplaying and #news look automated** — ~14–18 posts per account vs ~1.5–2 for organic tags.

# COMMAND ----------

# MAGIC %md
# MAGIC #### Most repeated texts

# COMMAND ----------

display(originals
        .groupBy("text")
        .agg(F.count("*").alias("posts"), F.countDistinct("did").alias("accounts"))
        .where("posts > 1")
        .orderBy(F.desc("posts"))
        .limit(30))

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Most repeated texts (originals, bots excluded)
# MAGIC
# MAGIC - **Holiday greetings are organic** — "Happy Halloween!" variants at ~1 post per account.
# MAGIC - **Emoji / "lol" reactions are common** — all under 20 characters, removed by the length filter.
# MAGIC - **Many posts are only a bare link** — text is the shortened URL; meaning lives in the link card.
# MAGIC - **Single accounts repeat one phrase hundreds of times** — e.g. "VOTE OR DIE" (372 posts, 1 account); missed by the repetitive rule.
# MAGIC - **Coordinated self-promotion** — one Bluesky profile link posted 645 times by 5 accounts.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Post Language Checks

# COMMAND ----------

DetectorFactory.seed = 0  # make results repeatable

silver = spark.table("workspace.topic_pulse.silver_posts")
bots = spark.table("workspace.topic_pulse.bot_accounts").select("did")

sample = (silver.where("NOT is_reply").join(bots, "did", "left_anti")
    .withColumn("clean", F.trim(F.regexp_replace("text", r"https?://\S+|www\.\S+|\S+\.\S+/\S*|@\S+", "")))
    .where(F.length("clean") >= 20)
    .orderBy(F.rand(seed=42)).limit(2000)
    .select("post_url", "langs", "clean")
    .toPandas())

def top_lang(t):
    try:
        best = detect_langs(t)[0]
        return pd.Series([best.lang, round(best.prob, 2)])
    except Exception:
        return pd.Series(["unknown", 0.0])

sample[["detected", "prob"]] = sample["clean"].apply(top_lang)

confident = sample[sample["prob"] >= 0.9]
summary = pd.DataFrame({
    "sampled": [len(sample)],
    "confident_detections": [len(confident)],
    "pct_detected_english": [round((confident["detected"] == "en").mean() * 100, 1)],
    "pct_detected_other": [round((confident["detected"] != "en").mean() * 100, 1)],
})
display(summary)
display(confident[confident["detected"] != "en"]["detected"].value_counts().rename_axis("lang").reset_index(name="posts"))
display(confident[confident["detected"] != "en"][["detected", "prob", "clean", "post_url"]].head(30))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Language tag accuracy (2,000 "English" originals, langdetect, confidence ≥ 0.9)
# MAGIC
# MAGIC - **~5% are not English** — about 99 of 1,827 confident detections are real mislabels (Japanese 40, German 21, Portuguese 16, Spanish 9, plus a few non-Latin scripts).
# MAGIC - **Japanese is the largest source** — likely apps defaulting the language tag to English.
# MAGIC - **~35 more were detector errors** — Dutch, Tagalog, Afrikaans etc. on short English text.

# COMMAND ----------

bots = spark.table("workspace.topic_pulse.bot_accounts").select("did")

halloween = (silver.join(bots, "did", "left_anti")
    .where(F.array_contains("tags", "halloween") | F.lower("text").contains("halloween"))
    .withColumn("hour_chicago", F.date_trunc("hour", F.from_utc_timestamp("event_ts", "America/Chicago")))
    .groupBy("hour_chicago")
    .agg(F.count("*").alias("posts"), F.countDistinct("did").alias("accounts"))
    .orderBy("hour_chicago"))

display(halloween)

# COMMAND ----------

# MAGIC %md
# MAGIC #### #halloween life cycle (posts mentioning or tagged Halloween, bots excluded, Chicago time)
# MAGIC
# MAGIC - **Clear build-up, peak, decay** — 5.5k (Oct 29, partial) → 34k (Oct 30) → **121k (Oct 31)** → 27k (Nov 1) → 8k (Nov 2).
# MAGIC - **Peak day has two humps** — noon (~7.6k/hour) and ~6 p.m. (~7.2k/hour, trick-or-treat time).
# MAGIC - **Organic** — ~0.85–0.9 accounts per post throughout.
# MAGIC - **Fast decay** — two days after the peak, ~7% of peak-day volume.
# MAGIC
# MAGIC **Implications:** daily windows capture a story's life cycle; rank stories by share of total hourly volume, not raw counts. DST visible in the data: Nov 1 01:00 Chicago appears twice — keep storage in UTC, convert only for display.