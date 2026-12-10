# Databricks notebook source
from pyspark.sql import functions as F, Window

# COMMAND ----------

SCHEMA      = "workspace.topic_pulse"        
SILVER      = f"{SCHEMA}.silver_posts"
BOTS        = f"{SCHEMA}.bot_accounts"
POST_TAGS   = f"{SCHEMA}.silver_post_hashtags"
GOLD_TAGS   = f"{SCHEMA}.gold_hashtag_daily"
GOLD_TOTALS = f"{SCHEMA}.gold_daily_totals"
GOLD_TRENDING = f"{SCHEMA}.gold_trending"
GOLD_STATUS = f"{SCHEMA}.gold_run_status"
GOLD_DOMAIN = f"{SCHEMA}.gold_domain_daily"
GOLD_LINK = f"{SCHEMA}.gold_link_daily"
SILVER_LINK = f"{SCHEMA}.silver_post_links"


# COMMAND ----------

NSFW_EXACT = [
    "sex", "sexy", "ass", "boobs", "tits", "cock", "dick", "pussy", "cum", "horny",
    "naked", "milf", "yiff", "rule34", "e621", "adult", "adultcontent", "lingerie",
    "bussy", "thicc", "booty", "feet", "footfetish", "smut", "spicy", "18", "r18", "bara", "goon", "gooning"
]
NSFW_SUBSTR = [
    "nsfw", "porn", "hentai", "onlyfans", "fansly", "xxx", "nude", "lewd", "18plus",
    "fetish", "kink", "bdsm", "gooner", "goon", "camgirl", "sexwork", "thirsttrap",
    "explicit", "erotic", "nsfl", "furrysfw_not", "hornyart", "sexyart", "bara", "furry"
]
NSFW_RE = "|".join(NSFW_SUBSTR)

TAG_RE = r"(?<![\w&#])#([\p{L}\p{M}\p{N}_]*[\p{L}\p{M}_][\p{L}\p{M}\p{N}_]*)"

# COMMAND ----------

LOOKBACK_DAYS  = 31
RETENTION_DAYS = 31

window_start = F.date_sub(F.current_date(), LOOKBACK_DAYS)
replace_pred = f"post_date >= date_sub(current_date(), {LOOKBACK_DAYS})"

# COMMAND ----------

silver = spark.table(SILVER)
bot_table = spark.table(BOTS)

# COMMAND ----------

# ---- source posts ----
posts = (
    silver
    .withColumn("post_date", F.col("event_date"))
    .where(F.col("post_date") >= window_start)
    .where(~F.col("is_reply"))
)
posts = posts.join(bot_table, "did", "left_anti")

regex_tags = F.transform(
    F.regexp_extract_all(F.col("text"), F.lit(TAG_RE), F.lit(1)), lambda t: F.lower(t)
)
field_tags = F.transform(
    F.coalesce(F.col("tags"), F.array().cast("array<string>")), lambda t: F.lower(F.regexp_replace(t, "^#", ""))
)
posts = posts.withColumn(
    "tags",
    F.array_distinct(
        F.filter(F.array_union(regex_tags, field_tags), lambda t: (F.length(t) > 0) & (F.length(t) <= 64))
    ),
)

# COMMAND ----------

# ---- drop whole posts carrying any NSFW tag ----
is_nsfw = F.exists("tags", lambda t: t.isin(NSFW_EXACT) | t.rlike(NSFW_RE))
clean = posts.where(~is_nsfw)

post_tags = (
    clean.where(F.size("tags") > 0)
    .select("did", "rkey", "post_date", F.explode("tags").alias("hashtag"))
)

# COMMAND ----------

(post_tags.write.format("delta").mode("overwrite")
    .option("replaceWhere", replace_pred)
    .saveAsTable(POST_TAGS))
spark.sql(f"DELETE FROM {POST_TAGS} WHERE post_date < date_sub(current_date(), {RETENTION_DAYS})")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Hashtags

# COMMAND ----------

# ---- gold: daily hashtag counts ----
gold_hashtag_daily = (
    spark.table(POST_TAGS)
    .where(F.col("post_date") >= window_start)
    .groupBy("post_date", "hashtag")
    .agg(
        F.count("*").alias("post_count"),
        F.countDistinct("did").alias("unique_authors"),
    )
)

# COMMAND ----------

(gold_hashtag_daily.write.format("delta").mode("overwrite")
    .option("replaceWhere", replace_pred)
    .saveAsTable(GOLD_TAGS))
spark.sql(f"DELETE FROM {GOLD_TAGS} WHERE post_date < date_sub(current_date(), {RETENTION_DAYS})")

# COMMAND ----------

# ---- check: yesterday's top 20 ----
display(
    spark.table(GOLD_TAGS)
    .where(F.col("post_date") == F.date_sub(F.current_date(), 1))
    .orderBy(F.desc("unique_authors"))
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Daily

# COMMAND ----------

gold_daily_totals = (clean
                     .groupBy("post_date")
                     .agg(
                         F.count("*").alias("total_posts"), 
                         F.count_distinct("did").alias("unique_authors"),
                         F.count_if(F.size("tags") > 0).alias("posts_with_tags"),
                         F.count_if(
                            F.col("link_url").isNotNull() & ~F.col("link_url").rlike(r"^https?://(www\.)?bsky\.app/")
                        ).alias("posts_with_links")
                     )
)

# COMMAND ----------

(gold_daily_totals.write.format("delta").mode("overwrite")
    .option("replaceWhere", replace_pred)
    .saveAsTable(GOLD_TOTALS))
spark.sql(f"DELETE FROM {GOLD_TOTALS} WHERE post_date < date_sub(current_date(), {RETENTION_DAYS})")

# COMMAND ----------

# MAGIC %md
# MAGIC #### LINKS

# COMMAND ----------

TRACKING_KEYS = [
    "fbclid", "gclid", "dclid", "msclkid", "igshid", "mc_cid", "mc_eid", "_hsenc", "_hsmi",
    "mkt_tok", "ref", "ref_src", "ref_url", "smid", "smtyp", "si", "feature", "share", "sh",
    "at_medium", "at_campaign", "cmpid", "s_cid", "ocid", "taid", "spm", "src", "source"
]
keys_sql = ", ".join(f"'{k}'" for k in TRACKING_KEYS)
EXCLUDE_DOMAINS = ["bsky.app", "go.bsky.app", "static.klipy.com", "media.tenor.com", "tenor.com", "giphy.com", "media.giphy.com"]

u = F.trim(F.col("link_url"))
u = F.when(u.rlike(r"^[a-zA-Z][a-zA-Z0-9+.-]*://"), u).otherwise(F.concat(F.lit("https://"), u))

# COMMAND ----------

silver_post_links = (
    clean
    .where(F.col("link_url").isNotNull())
    .withColumn("u", u)
    .withColumn("host", F.regexp_replace(F.lower(F.expr("try_parse_url(u, 'HOST')")), r"^(www|m|mobile|amp)\.", ""))
    .withColumn("path", F.regexp_replace(F.coalesce(F.expr("try_parse_url(u, 'PATH')"), F.lit("")), "/+$", ""))
    .withColumn("params", F.expr(f"""
        filter(split(coalesce(try_parse_url(u, 'QUERY'), ''), '&'),
               p -> p != ''
                    AND NOT lower(split(p, '=')[0]) LIKE 'utm\\_%'
                    AND NOT array_contains(array({keys_sql}), lower(split(p, '=')[0])))
    """))
    # YouTube: youtu.be/ID and /shorts/ID -> youtube.com/watch?v=ID; watch keeps only v
    .withColumn("yt_id", F.when(F.col("host") == "youtu.be", F.regexp_extract("path", r"^/([^/]+)", 1))
                          .when((F.col("host") == "youtube.com") & F.col("path").startswith("/shorts/"),
                                F.regexp_extract("path", r"^/shorts/([^/]+)", 1)))
    .withColumn("host", F.when(F.col("host") == "youtu.be", F.lit("youtube.com")).otherwise(F.col("host")))
    .withColumn("path", F.when(F.col("yt_id").isNotNull(), F.lit("/watch")).otherwise(F.col("path")))
    .withColumn("params", F.when(F.col("yt_id").isNotNull(), F.array(F.concat(F.lit("v="), F.col("yt_id"))))
                           .when((F.col("host") == "youtube.com") & (F.col("path") == "/watch"),
                                 F.expr("filter(params, p -> split(p, '=')[0] = 'v')"))
                           .otherwise(F.col("params")))
    .withColumn("query", F.array_join(F.array_sort("params"), "&"))
    .withColumn("url_norm", F.concat(
        F.col("host"), F.col("path"),
        F.when(F.col("query") != "", F.concat(F.lit("?"), F.col("query"))).otherwise(F.lit("")),
    ))
    .select(
        "did", "rkey", "post_date", "url_norm",
        F.col("host").alias("domain"),
        F.nullif(F.trim(F.col("link_title")), F.lit("")).alias("link_title"),
    )
    .where(F.col("domain").isNotNull() & (F.col("domain") != ""))
    .where(~F.col("domain").isin(EXCLUDE_DOMAINS))
    .dropDuplicates(["did", "rkey", "url_norm"])
)

# COMMAND ----------

(silver_post_links.write.format("delta").mode("overwrite")
    .option("replaceWhere", replace_pred)
    .saveAsTable(SILVER_LINK))
spark.sql(f"DELETE FROM {SILVER_LINK} WHERE post_date < date_sub(current_date(), {RETENTION_DAYS})")

# COMMAND ----------

recent_links = spark.table(SILVER_LINK).where(F.col("post_date") >= window_start)

gold_links = (
    recent_links
    .groupBy("post_date", "url_norm")
    .agg(
        F.first("domain").alias("domain"),
        F.mode("link_title").alias("link_title"),
        F.count("*").alias("post_count"),
        F.countDistinct("did").alias("unique_authors"),
    )
)

# COMMAND ----------

(gold_links.write.format("delta").mode("overwrite")
    .option("replaceWhere", replace_pred)
    .saveAsTable(GOLD_LINK))
spark.sql(f"DELETE FROM {GOLD_LINK} WHERE post_date < date_sub(current_date(), {RETENTION_DAYS})")

# COMMAND ----------

gold_domain = (
    recent_links
    .groupBy("post_date", "domain")
    .agg(
        F.count("*").alias("post_count"),
        F.countDistinct("did").alias("unique_authors"),
        F.countDistinct("url_norm").alias("distinct_links"),
    )
)

# COMMAND ----------

(gold_domain.write.format("delta").mode("overwrite")
    .option("replaceWhere", replace_pred)
    .saveAsTable(GOLD_DOMAIN))
spark.sql(f"DELETE FROM {GOLD_DOMAIN} WHERE post_date < date_sub(current_date(), {RETENTION_DAYS})")

# COMMAND ----------

display(
    spark.table(GOLD_LINK)
    .where(F.col("post_date") == F.date_sub(F.current_date(), 1))
    .orderBy(F.desc("unique_authors"))
    .limit(20)
)

# COMMAND ----------

display(
    spark.table(GOLD_DOMAIN)
    .where(F.col("post_date") == F.date_sub(F.current_date(), 1))
    .orderBy(F.desc("unique_authors"))
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Trending

# COMMAND ----------

GOLD_TRENDING = f"{SCHEMA}.gold_trending"
K, TOP_N = 10, 50
MIN_AUTHORS = {"day": 20, "week": 50, "month": 100}

# COMMAND ----------

as_of = F.date_sub(F.current_date(), 1)
between = lambda a, b: F.col("post_date").between(F.date_sub(as_of, a), F.date_sub(as_of, b))

# COMMAND ----------

tags = spark.table(POST_TAGS).select(F.lit("hashtag").alias("kind"), F.col("hashtag").alias("key"),
                                     "did", "post_date", F.lit(None).cast("string").alias("title"))
links = spark.table(SILVER_LINK).select(F.lit("link").alias("kind"), F.col("url_norm").alias("key"),
                                       "did", "post_date", F.col("link_title").alias("title"))
domains = spark.table(SILVER_LINK).select(F.lit("domain").alias("kind"), F.col("domain").alias("key"),
                                         "did", "post_date", F.lit(None).cast("string").alias("title"))
entities = tags.unionByName(links).unionByName(domains).where(between(30, 0))

# COMMAND ----------

# unique authors per key for every window in one pass
counts = entities.groupBy("kind", "key").agg(
    F.mode("title").alias("title"),
    F.countDistinct(F.when(between(0, 0), F.col("did"))).alias("day"),
    F.countDistinct(F.when(between(6, 0), F.col("did"))).alias("week"),
    F.countDistinct("did").alias("month"),
    F.countDistinct(F.when(between(13, 7), F.col("did"))).alias("week_base"),
)

# COMMAND ----------

# day baseline = average daily authors over the previous 7 days
day_base = (entities.where(between(7, 1))
            .groupBy("kind", "key", "post_date").agg(F.countDistinct("did").alias("a"))
            .groupBy("kind", "key").agg((F.sum("a") / 7).alias("day_base")))

c = counts.join(day_base, ["kind", "key"], "left").fillna(0)

# COMMAND ----------

def rows(window, cur, base):
    score = (F.col(cur) + K) / (F.col(base) + K) if base else F.col(cur).cast("double")
    return c.select("kind", "key", "title",
                    F.lit(window).alias("window"),
                    F.col(cur).alias("current_authors"),
                    (F.col(base) if base else F.lit(None)).cast("double").alias("baseline_authors"),
                    score.alias("score"))

w = Window.partitionBy("window", "kind").orderBy(F.desc("score"), F.desc("current_authors"))

# COMMAND ----------

trending = (
    rows("day", "day", "day_base")
    .unionByName(rows("week", "week", "week_base"))
    .unionByName(rows("month", "month", None))
    .where(F.col("current_authors") >= F.when(F.col("window") == "day", MIN_AUTHORS["day"])
                                         .when(F.col("window") == "week", MIN_AUTHORS["week"])
                                         .otherwise(MIN_AUTHORS["month"]))
    .withColumn("rank", F.row_number().over(w))
    .where(F.col("rank") <= TOP_N)
    .withColumn("as_of_date", as_of)
    .withColumn("computed_at", F.current_timestamp())
)

trending.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_TRENDING)

# COMMAND ----------

display(spark.table(GOLD_TRENDING).where("window = 'day' AND kind = 'link'").orderBy("rank").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Status

# COMMAND ----------

(spark.table(SILVER).agg(F.max("event_ts").alias("max_event_ts"))
    .select(F.current_timestamp().alias("run_ts"), "max_event_ts",
            F.lit(spark.table(GOLD_TRENDING).count()).alias("trending_rows"))
    .write.format("delta").mode("append").saveAsTable(GOLD_STATUS))

# COMMAND ----------

