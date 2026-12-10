# Databricks notebook source
import os, time
import numpy as np
import pandas as pd
import torch
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, FloatType
from sentence_transformers import SentenceTransformer


# COMMAND ----------

TOPIC_INPUT_TABLE = "workspace.topic_pulse.topic_input_posts"
N = 10_000
POSTS_PER_DAY = 620_000

# COMMAND ----------

# MAGIC %md
# MAGIC #### Initial Test

# COMMAND ----------

torch.set_num_threads(os.cpu_count())
print("CPU cores:", os.cpu_count())

texts = (spark.table(TOPIC_INPUT_TABLE)
              .orderBy(F.rand(seed=42)).limit(N)
              .select("embed_text").toPandas()["embed_text"].tolist())
print(len(texts), "posts loaded")

# COMMAND ----------

def time_model(name, texts, batch_size=64):
    model = SentenceTransformer(name, device="cpu")
    model.encode(texts[:200], batch_size=batch_size)          # warm-up
    start = time.time()
    vecs = model.encode(texts, batch_size=batch_size, show_progress_bar=False)
    secs = time.time() - start
    rate = len(texts) / secs
    return {
        "model": name,
        "posts": len(texts),
        "seconds": round(secs, 1),
        "posts_per_sec": round(rate),
        "minutes_per_day": round(POSTS_PER_DAY / rate / 60, 1),
        "dims": vecs.shape[1],
    }, vecs

# COMMAND ----------

results, vectors = [], {}
for name in ["sentence-transformers/all-MiniLM-L6-v2"]:
    row, vecs = time_model(name, texts)
    results.append(row)
    vectors[name] = vecs
    print(row)

display(pd.DataFrame(results))

# COMMAND ----------

vecs = vectors["sentence-transformers/all-MiniLM-L6-v2"]
vecs = vecs / np.linalg.norm(vecs, axis=1, keepdims=True)

rng = np.random.default_rng(7)
for i in rng.choice(len(texts), 5, replace=False):
    sims = vecs @ vecs[i]
    top = np.argsort(-sims)[1:6]
    print(f"\n=== {texts[i][:150]}")
    for j in top:
        print(f"  {sims[j]:.2f}  {texts[j][:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC #### mapInPandas Test

# COMMAND ----------

TOPIC_INPUT_TABLE = "workspace.topic_pulse.topic_input_posts"
MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
N = 20_000
PARTITIONS = 32
THREADS_PER_TASK = 1
POSTS_PER_DAY = 620_000

# COMMAND ----------

sample = (spark.table(TOPIC_INPUT_TABLE)
               .orderBy(F.rand(seed=42)).limit(N)
               .select("did", "rkey", "embed_text")
               .repartition(PARTITIONS))

# COMMAND ----------

OUT_SCHEMA = StructType([
    StructField("did", StringType()),
    StructField("rkey", StringType()),
    StructField("embedding", ArrayType(FloatType())),
])

# COMMAND ----------

MODEL_PATH = "/Volumes/workspace/topic_pulse/raw/_models/all-MiniLM-L6-v2"
SentenceTransformer(MODEL_NAME, device="cpu").save(MODEL_PATH)
display(dbutils.fs.ls(MODEL_PATH))

# COMMAND ----------

def embed_partitions(batches):
    import os, torch
    os.environ["HF_HOME"] = "/tmp/hf"
    from sentence_transformers import SentenceTransformer
    torch.set_num_threads(THREADS_PER_TASK)
    model = SentenceTransformer(MODEL_PATH, device="cpu")
    model.max_seq_length = 64
    for pdf in batches:
        vecs = model.encode(pdf["embed_text"].tolist(), batch_size=64, show_progress_bar=False)
        yield pd.DataFrame({"did": pdf["did"], "rkey": pdf["rkey"], "embedding": list(vecs.astype("float32"))})

embedded = sample.mapInPandas(embed_partitions, schema=OUT_SCHEMA)

# COMMAND ----------

start = time.time()
embedded.write.format("noop").mode("overwrite").save()
secs = time.time() - start
rate = N / secs

display(pd.DataFrame([{
    "posts": N,
    "partitions": PARTITIONS,
    "threads_per_task": THREADS_PER_TASK,
    "seconds": round(secs, 1),
    "posts_per_sec": round(rate),
    "minutes_per_day": round(POSTS_PER_DAY / rate / 60, 1),
    "vs_driver_only": f"{rate / 52:.1f}x",
}]))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Classifier Embedding

# COMMAND ----------

EMB_TABLE = "workspace.topic_pulse.topic_sample_embeddings"
N = 50_000

sample = (spark.table(TOPIC_INPUT_TABLE)
               .orderBy(F.rand(seed=42)).limit(N)
               .select("did", "rkey", "embed_text")
               .repartition(PARTITIONS))

EMB_SCHEMA = StructType([
    StructField("did", StringType()),
    StructField("rkey", StringType()),
    StructField("embed_text", StringType()),
    StructField("embedding", ArrayType(FloatType())),
])

# COMMAND ----------

def embed_with_text(batches):
    import os, torch
    os.environ["HF_HOME"] = "/tmp/hf"
    from sentence_transformers import SentenceTransformer
    torch.set_num_threads(THREADS_PER_TASK)
    model = SentenceTransformer(MODEL_PATH, device="cpu")
    model.max_seq_length = 64
    for pdf in batches:
        vecs = model.encode(pdf["embed_text"].tolist(), batch_size=64, show_progress_bar=False)
        yield pd.DataFrame({"did": pdf["did"], "rkey": pdf["rkey"], "embed_text": pdf["embed_text"],
                            "embedding": list(vecs.astype("float32"))})

# COMMAND ----------

start = time.time()
sample.mapInPandas(embed_with_text, schema=EMB_SCHEMA).write.mode("overwrite").saveAsTable(EMB_TABLE)
print(f"embedded {N:,} posts in {time.time() - start:.0f}s")

# COMMAND ----------

from pyspark.ml.functions import array_to_vector, vector_to_array
from pyspark.ml.feature import Normalizer
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

K = 25

emb = spark.table(EMB_TABLE).withColumn("vec", array_to_vector("embedding"))
emb = Normalizer(inputCol="vec", outputCol="features", p=2.0).transform(emb)

kmeans_model = KMeans(k=K, seed=42, featuresCol="features", predictionCol="cluster", maxIter=30).fit(emb)
clustered = kmeans_model.transform(emb)

print("silhouette (cosine):", round(ClusteringEvaluator(featuresCol="features", predictionCol="cluster",
                                                        distanceMeasure="cosine").evaluate(clustered), 3))
display(clustered.groupBy("cluster").count().orderBy("cluster"))

# COMMAND ----------

from pyspark.ml.feature import RegexTokenizer, StopWordsRemover
from pyspark.sql import Window

tok = RegexTokenizer(inputCol="embed_text", outputCol="tokens", pattern=r"\W+")
sw = StopWordsRemover(inputCol="tokens", outputCol="words")
words = sw.transform(tok.transform(clustered.select("cluster", "embed_text")))

terms = (words.select("cluster", F.explode("words").alias("w")).where(F.length("w") >= 3)
              .groupBy("cluster", "w").count())
avg_words = terms.agg((F.sum("count") / K).alias("avg_words"))

scored_terms = (terms
    .join(terms.groupBy("w").agg(F.sum("count").alias("w_total")), "w")
    .join(terms.groupBy("cluster").agg(F.sum("count").alias("c_total")), "cluster")
    .crossJoin(avg_words)
    .where("count >= 5")
    .withColumn("score", (F.col("count") / F.col("c_total")) * F.log(1 + F.col("avg_words") / F.col("w_total"))))

top_words = (scored_terms
    .withColumn("rn", F.row_number().over(Window.partitionBy("cluster").orderBy(F.desc("score"))))
    .where("rn <= 10")
    .groupBy("cluster").agg(F.concat_ws(", ", F.collect_list("w")).alias("top_words")))

examples = (clustered
    .withColumn("rn", F.row_number().over(Window.partitionBy("cluster").orderBy(F.rand(seed=1))))
    .where("rn <= 3")
    .groupBy("cluster").agg(F.concat_ws("  ||  ", F.collect_list(F.substring("embed_text", 1, 120))).alias("examples")))

display(clustered.groupBy("cluster").count()
                 .join(top_words, "cluster").join(examples, "cluster")
                 .orderBy(F.desc("count")))

# COMMAND ----------

from pyspark.ml import Pipeline
from pyspark.ml.feature import HashingTF, IDF
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

labeled = clustered.select("embed_text", F.col("cluster").cast("double").alias("label"))
train, test = labeled.randomSplit([0.8, 0.2], seed=42)

pipe = Pipeline(stages=[
    RegexTokenizer(inputCol="embed_text", outputCol="tokens", pattern=r"\W+"),
    StopWordsRemover(inputCol="tokens", outputCol="words"),
    HashingTF(inputCol="words", outputCol="tf", numFeatures=1 << 18),
    IDF(inputCol="tf", outputCol="tfidf", minDocFreq=3),
    LogisticRegression(featuresCol="tfidf", labelCol="label", maxIter=50, regParam=0.01),
])
clf = pipe.fit(train)

pred = clf.transform(test).withColumn("conf", F.array_max(vector_to_array("probability")))
ev = lambda m, df: MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName=m).evaluate(df)

print("accuracy:", round(ev("accuracy", pred), 3), "| weighted F1:", round(ev("f1", pred), 3))
for t in [0.5, 0.7]:
    conf = pred.where(F.col("conf") >= t)
    print(f"conf >= {t}: coverage {conf.count() / pred.count() * 100:.1f}%, accuracy {ev('accuracy', conf):.3f}")

# COMMAND ----------

all_posts = spark.table(TOPIC_INPUT_TABLE).select("did", "rkey", "event_date", "embed_text")
n_all = all_posts.count()

start = time.time()
(clf.transform(all_posts)
    .withColumn("conf", F.array_max(vector_to_array("probability")))
    .select("did", "rkey", "event_date", F.col("prediction").cast("int").alias("cluster"), "conf")
    .write.format("noop").mode("overwrite").save())
secs = time.time() - start

print(f"scored {n_all:,} posts in {secs:.0f}s -> {n_all / secs:,.0f} posts/sec "
      f"-> one day (~620k) in {620_000 / (n_all / secs) / 60:.1f} min")

# COMMAND ----------

TOPIC_MAP = {
    24: "Sports", 13: "Gaming", 1: "Gaming",
    0: "Movies & TV", 18: "Movies & TV",
    11: "Music", 6: "Art",
    9: "Tech & AI", 10: "Tech & AI",
    3: "Money & markets",
    15: "US politics", 17: "US politics", 4: "US politics", 23: "US politics", 14: "US politics",
    22: "World news", 8: "World news",
    2: "Holidays & events", 21: "Holidays & events",
    5: "Daily life", 20: "Daily life", 7: "Daily life", 12: "Daily life",
}
DROP = [16, 19]

from pyspark.ml.feature import StringIndexer, NGram, SQLTransformer

mapping = spark.createDataFrame(list(TOPIC_MAP.items()), "cluster int, topic string")

topic_labeled = (clustered.where(~F.col("cluster").isin(DROP))
                          .join(mapping, "cluster")
                          .select("embed_text", "topic"))
train, test = topic_labeled.randomSplit([0.8, 0.2], seed=42)

pipe = Pipeline(stages=[
    StringIndexer(inputCol="topic", outputCol="label"),
    RegexTokenizer(inputCol="embed_text", outputCol="tokens", pattern=r"[^\w#]+"),
    StopWordsRemover(inputCol="tokens", outputCol="words"),
    NGram(n=2, inputCol="words", outputCol="bigrams"),
    SQLTransformer(statement="SELECT *, concat(words, bigrams) AS terms FROM __THIS__"),
    HashingTF(inputCol="terms", outputCol="tf", numFeatures=1 << 19),
    IDF(inputCol="tf", outputCol="tfidf", minDocFreq=3),
    LogisticRegression(featuresCol="tfidf", labelCol="label", maxIter=50, regParam=0.01),
])
topic_clf = pipe.fit(train)

pred = topic_clf.transform(test).withColumn("conf", F.array_max(vector_to_array("probability")))
print("accuracy:", round(ev("accuracy", pred), 3), "| weighted F1:", round(ev("f1", pred), 3))
for t in [0.5, 0.6, 0.7]:
    conf = pred.where(F.col("conf") >= t)
    print(f"conf >= {t}: coverage {conf.count() / pred.count() * 100:.1f}%, accuracy {ev('accuracy', conf):.3f}")

labels = topic_clf.stages[0].labels
display(pred.groupBy("label").agg(
            F.count("*").alias("posts"),
            F.round(F.avg((F.col("prediction") == F.col("label")).cast("int")) * 100, 1).alias("pct_correct"))
        .withColumn("topic", F.element_at(F.array(*[F.lit(l) for l in labels]), F.col("label").cast("int") + 1))
        .orderBy("pct_correct"))

# COMMAND ----------

from pyspark.ml.linalg import DenseVector

centers = kmeans_model.clusterCenters()
center_df = spark.createDataFrame(
    [(i, [float(x) for x in (c / np.linalg.norm(c))]) for i, c in enumerate(centers)],
    "cluster int, center array<float>")

KEEP_SHARE = 0.6   # keep the 60% of posts closest to their cluster center

scored = (clustered.where(~F.col("cluster").isin(DROP))
    .join(center_df, "cluster")
    .withColumn("emb", vector_to_array("features"))
    .withColumn("sim", F.aggregate(F.zip_with("emb", "center", lambda a, b: a * b), F.lit(0.0), lambda acc, x: acc + x))
    .withColumn("rank_pct", F.percent_rank().over(Window.partitionBy("cluster").orderBy(F.desc("sim")))))

clean = (scored.where(F.col("rank_pct") <= KEEP_SHARE)
               .join(mapping, "cluster")
               .select("embed_text", "topic"))

counts = clean.groupBy("topic").count()
n_topics = counts.count()
total = clean.count()
weights = counts.withColumn("weight", F.lit(total) / (F.lit(n_topics) * F.col("count"))).select("topic", "weight")
clean = clean.join(weights, "topic")

train, test = clean.randomSplit([0.8, 0.2], seed=42)
pipe.getStages()[-1].setWeightCol("weight")
topic_clf = pipe.fit(train)

pred = topic_clf.transform(test).withColumn("conf", F.array_max(vector_to_array("probability")))
print("accuracy:", round(ev("accuracy", pred), 3), "| weighted F1:", round(ev("f1", pred), 3))
for t in [0.5, 0.6, 0.7]:
    conf = pred.where(F.col("conf") >= t)
    print(f"conf >= {t}: coverage {conf.count() / pred.count() * 100:.1f}%, accuracy {ev('accuracy', conf):.3f}")

labels = topic_clf.stages[0].labels
display(pred.groupBy("label").agg(
            F.count("*").alias("posts"),
            F.round(F.avg((F.col("prediction") == F.col("label")).cast("int")) * 100, 1).alias("pct_correct"))
        .withColumn("topic", F.element_at(F.array(*[F.lit(l) for l in labels]), F.col("label").cast("int") + 1))
        .orderBy("pct_correct"))

# COMMAND ----------

from pyspark.ml.classification import NaiveBayes

base = pipe.getStages()[:-1]   # everything except the classifier

def evaluate(name, clf_stage):
    model = Pipeline(stages=base + [clf_stage]).fit(train)
    p = model.transform(test).withColumn("conf", F.array_max(vector_to_array("probability")))
    row = {"model": name, "accuracy": round(ev("accuracy", p), 3), "f1": round(ev("f1", p), 3)}
    for t in [0.5, 0.7]:
        c = p.where(F.col("conf") >= t)
        row[f"coverage@{t}"] = round(c.count() / p.count() * 100, 1)
        row[f"accuracy@{t}"] = round(ev("accuracy", c), 3)
    return row

results = [evaluate(f"logreg reg={r}", LogisticRegression(featuresCol="tfidf", labelCol="label",
                                                           weightCol="weight", maxIter=50, regParam=r))
           for r in [0.001, 0.01, 0.05]]
results.append(evaluate("naive bayes", NaiveBayes(featuresCol="tf", labelCol="label", weightCol="weight",
                                                   modelType="multinomial", smoothing=1.0)))
display(pd.DataFrame(results))

# COMMAND ----------

nb = Pipeline(stages=base + [NaiveBayes(featuresCol="tf", labelCol="label", weightCol="weight",
                                        modelType="multinomial", smoothing=1.0)]).fit(train)
p = nb.transform(test).withColumn("conf", F.array_max(vector_to_array("probability")))
display(pd.DataFrame([{
    "threshold": t,
    "coverage_pct": round(p.where(F.col("conf") >= t).count() / p.count() * 100, 1),
    "accuracy": round(ev("accuracy", p.where(F.col("conf") >= t)), 3),
} for t in [0.7, 0.8, 0.9, 0.95]]))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Topic classifier (TF-IDF + Naive Bayes, trained on embedding-cluster labels)
# MAGIC
# MAGIC - **Setup** — 50k posts embedded (MiniLM), k-means k=25, merged to 11 topics; trained on the 60% of posts closest to their cluster center, topics weighted equally.
# MAGIC - **Naive Bayes beats logistic regression** — 62% overall accuracy vs 56–59%, and better coverage at every confidence level.
# MAGIC - **Operating point: confidence ≥ 0.9** — 50% of posts labeled at ~81% accuracy; the rest go to "Other".
# MAGIC - **Scoring is fast** — ~9,600 posts/sec, about 1 minute per day of posts.
# MAGIC - **Caveat** — measured on cleaned test posts; validate on 300 hand-labeled posts.
# MAGIC
# MAGIC **Next:** park topics; build v0 trending app on hashtags and links; later, retrain on a 200k sample.

# COMMAND ----------

