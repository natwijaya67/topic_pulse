# Topic Pulse: What Is Bluesky Talking About Right Now?

<div align="center">

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?style=for-the-badge)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white)
![PyTorch](https://img.shields.io/badge/PyTorch-EE4C2C?style=for-the-badge&logo=pytorch&logoColor=white)
![Hugging Face](https://img.shields.io/badge/Sentence_Transformers-FFD21E?style=for-the-badge&logo=huggingface&logoColor=black)
![Bluesky](https://img.shields.io/badge/Bluesky-0285FF?style=for-the-badge&logo=bluesky&logoColor=white)

</div>

---

<div align="center">

**A streaming medallion pipeline that collects the Bluesky firehose every 30 minutes, filters out bots and spam, and ranks the hashtags, links and websites that are rising above their normal level.**

Built entirely on Databricks Free Edition with no paid tools or APIs.

</div>

![Topic Pulse app header with top story and breakout hashtag](docs/screenshots/app_header.png)

---

## Project Overview

**Problem:** What are people on Bluesky talking about right now, across hashtags, links and news sources? Raw post counts are easy to game: one bot posting a tag thousands of times, or an everyday tag like #art, will always look "popular" without being news.

**Solution:** An end-to-end pipeline on Databricks that:
- Replays the Bluesky Jetstream firehose from a saved cursor every 30 minutes, so no events are missed between runs
- Cleans events through Bronze → Silver → Gold Delta tables, keeping English posts and respecting deletes
- Flags automated accounts with five bot rules and filters NSFW content
- Normalizes links so one article shared several ways counts once
- Ranks items by **unique authors** against **their own usual level**, and serves the results in a Streamlit app

---

## Key Findings

From the exploratory analysis in `eda/06_eda.py`:

<table>
<tr>
<td width="33%" align="center">
<h3>~5% Mislabelled</h3>
<b>Posts tagged English</b><br/>
that aren't<br/><br/>
99 of 1,827 confident detections<br/>
were another language<br/><br/>
Japanese is the largest source
</td>
<td width="33%" align="center">
<h3>Spam Networks</h3>
<b>#dlsite:</b><br/>
19,795 posts<br/>
from just 84 accounts<br/><br/>
Led to the domain/hashtag<br/>
flooding bot rule
</td>
<td width="33%" align="center">
<h3>121k Peak</h3>
<b>#halloween life cycle:</b><br/>
34k (Oct 30) → 121k (Oct 31)<br/><br/>
Down to ~7% of peak<br/>
two days later<br/><br/>
Trends rise and fade fast
</td>
</tr>
</table>

More findings:
- **Video beats news:** YouTube appears in ~10× more posts than the top news site, while news outlets are spread across thousands of accounts.
- **Self-labels aren't enough:** #nsfw was common even after the self-label filter, so Gold also filters NSFW hashtags.

---

## Architecture

![Topic Pulse pipeline](docs/architecture.png)

```mermaid
graph LR
    A[Bluesky Jetstream] --> B[UC Volume: raw Parquet]
    B --> C[Bronze: bronze_events]
    C --> D[Silver: silver_posts + deleted_posts]
    D --> E[bot_accounts]
    D --> F[Gold: daily counts + gold_trending]
    E --> F
    F --> G[Streamlit app on Databricks Apps]
    D --> H[topic_input_posts]
    E --> H
    H --> I[Topic model prototype]
```

<div align="center">

### Tech Stack

| Category | Technologies |
|----------|-------------|
| **Languages** | ![Python](https://img.shields.io/badge/-Python-3776AB?logo=python&logoColor=white) ![SQL](https://img.shields.io/badge/-SQL-4479A1?logo=databricks&logoColor=white) |
| **Data Source** | ![Bluesky](https://img.shields.io/badge/-Bluesky_Jetstream-0285FF?logo=bluesky&logoColor=white) ![WebSockets](https://img.shields.io/badge/-WebSockets-010101) |
| **Platform** | ![Databricks](https://img.shields.io/badge/-Databricks_Free_Edition-FF3621?logo=databricks&logoColor=white) ![Unity Catalog](https://img.shields.io/badge/-Unity_Catalog-FF3621?logo=databricks&logoColor=white) ![Jobs](https://img.shields.io/badge/-Databricks_Jobs-FF3621?logo=databricks&logoColor=white) |
| **Data Processing** | ![PySpark](https://img.shields.io/badge/-PySpark-E25A1C?logo=apachespark&logoColor=white) ![Auto Loader](https://img.shields.io/badge/-Auto_Loader-FF3621?logo=databricks&logoColor=white) ![Pandas](https://img.shields.io/badge/-Pandas-150458?logo=pandas&logoColor=white) ![NumPy](https://img.shields.io/badge/-NumPy-013243?logo=numpy&logoColor=white) |
| **Storage** | ![Delta Lake](https://img.shields.io/badge/-Delta_Lake-00ADD4) ![Parquet](https://img.shields.io/badge/-Parquet-50ABF1?logo=apacheparquet&logoColor=white) |
| **Machine Learning** | ![Spark MLlib](https://img.shields.io/badge/-Spark_MLlib-E25A1C?logo=apachespark&logoColor=white) ![PyTorch](https://img.shields.io/badge/-PyTorch-EE4C2C?logo=pytorch&logoColor=white) ![Sentence Transformers](https://img.shields.io/badge/-Sentence_Transformers-FFD21E?logo=huggingface&logoColor=black) ![langdetect](https://img.shields.io/badge/-langdetect-3776AB?logo=python&logoColor=white) |
| **Visualization** | ![Streamlit](https://img.shields.io/badge/-Streamlit-FF4B4B?logo=streamlit&logoColor=white) ![Altair](https://img.shields.io/badge/-Altair-1F77B4?logo=vega&logoColor=white) |
| **Serving** | ![Databricks Apps](https://img.shields.io/badge/-Databricks_Apps-FF3621?logo=databricks&logoColor=white) ![SQL Warehouse](https://img.shields.io/badge/-SQL_Warehouse-FF3621?logo=databricks&logoColor=white) |

</div>

**Data Flow:**
1. **Collect:** `pipeline/00_collect_job.py` runs the collector in `collector/collect.py`, which replays Jetstream from a saved cursor until it catches up and writes Parquet files to a Unity Catalog volume. The cursor is saved last, so a failed run is replayed instead of leaving a gap.
2. **Bronze:** `pipeline/03_bronze.py` uses Auto Loader to pick up new files, parse the JSON into columns and keep the raw event for reprocessing → `bronze_events`.
3. **Silver:** `pipeline/04_silver.py` uses `foreachBatch` + `MERGE` to keep English posts, deduplicate on author + record key, apply deletes and drop self-labelled NSFW posts → `silver_posts`, `deleted_posts`.
4. **Bots:** `pipeline/07_bot_accounts.py` flags automated accounts with five rules: posting on a timer, repeated text, extreme volume, domain/hashtag flooding and identical posts → `bot_accounts`.
5. **Gold:** `pipeline/10_gold_v0.py` extracts hashtags and normalized links from eligible posts and builds daily counts and the ranked trending lists → `silver_post_hashtags`, `silver_post_links`, `gold_*` tables.
6. **Retention:** `pipeline/11_retention.py` trims Bronze, Silver and the raw files to 31 days once a day and vacuums.
7. **Topic input:** `pipeline/08_topic_input_posts.py` builds `topic_input_posts` for topic modelling: original, non-bot, non-NSFW posts with links and mentions stripped, at least 20 characters and mostly Latin script.
8. **Serve:** `app/app.py` is a Streamlit app on Databricks Apps that reads Gold through a SQL warehouse, caching query results for 30 minutes to match the pipeline.

Eligible posts for Gold are English original posts (not replies), not from a flagged bot account, and not carrying an NSFW hashtag. Every table and column is described in the [data dictionary](docs/data_dictionary.md).

---

## Design Decisions

- **Rank by unique authors, not post count.** One account posting a hashtag 50 times counts once, so spam and bots that slip through can't top the lists.
- **Trending means "above its own normal".** Each item is scored as `(authors now + 10) ÷ (usual authors + 10)`. The daily list compares yesterday with the average of the 7 days before it, and the weekly list compares the last 7 days with the 7 before that. Evergreen tags stay off the trending list, while breaking news rises fast. The +10 stops tiny tags from producing huge ratios. The 31-day list has no earlier month to compare against, so it ranks by size and is labelled "Most used" in the app.
- **Minimum audience.** An item needs at least 20 authors (day), 50 (week) or 100 (31 days) to be ranked. The top 50 per list are kept.
- **Normalize links before counting.** Tracking parameters (`utm_*`, `fbclid`, etc.), `www.`/`m.`/`mobile.`/`amp.` hosts and YouTube short links are cleaned so one article shared several ways counts as one link. Bluesky's own links and GIF hosts are excluded.
- **Serving tables instead of a star schema.** Gold is a set of pre-aggregated tables (daily hashtag, link, domain and total counts, plus the trending lists), so the app reads them without joins.
- **Deletes are respected.** When a post is deleted on Bluesky it is removed from Silver and blocked from being re-added.

---

## Interactive Features

### Trending Lists
- **Last day, Last 7 days and Last 31 days**, each with Hashtags, Links and Domains tabs
- Every row shows its author count, how far above normal it is, a 14-day sparkline and a link out
- Selecting a row opens its daily history chart

![Trending links over the last 7 days](docs/screenshots/app_trending.png)

### Top Cards
- **Top story yesterday:** the most-shared link, matched to a trending hashtag when one appears in its headline
- **Top breakout hashtag:** the hashtag furthest above its normal level

### Explore
- **Spike map:** plots each item's usual daily level against how far above normal it is, separating spiking items from evergreen ones
- **Weekly rhythms:** a weekday heatmap of the top hashtags over the last 4 weeks that shows weekly rituals

![Weekly rhythms heatmap of top hashtags](docs/screenshots/app_weekly_rhythms.png)

### Header & About
- The latest complete day, its post and author totals, and when the pipeline last updated
- An About tab explaining how posts are filtered, counted and scored

---

## Topic Modelling (Prototype)

Tested in `eda/09_timing_test.py`:
- **Setup:** 50k-post sample embedded with all-MiniLM-L6-v2, clustered with k-means (k = 25) and merged to 11 topics
- **Classifier:** TF-IDF Naive Bayes beat logistic regression (62% vs 56–59% accuracy)
- **Operating point:** at confidence ≥ 0.9 it labels about half of posts at ~81% accuracy
- **Speed:** ~9,600 posts/sec, about a minute for one day of posts, so topics stay on CPU (Free Edition has no GPU)

---

## Getting Started

### Prerequisites
```bash
Databricks Free Edition workspace
SQL warehouse (for the app)
```

### Setup
1. Run `setup/01_setup.dbquery.ipynb` to create the `workspace.topic_pulse` schema and the `raw` volume.
2. Import `pipeline/` into the workspace and create a job with the tasks in order: collect → bronze → silver → bot accounts → gold → retention, scheduled every 30 minutes.
3. Create a Databricks App from `app/`, add your SQL warehouse as a resource with the key `sql-warehouse`, and grant the app's service principal `USE CATALOG`, `USE SCHEMA` and `SELECT` on the schema.
4. Optionally run `checks/02_check_landing.py` and `checks/05_silver_checks.py` to verify the landing files and Silver.

---

## Project Structure
```
topic_pulse/
│
├── README.md                          # You are here
│
├── setup/
│   └── 01_setup.dbquery.ipynb         # One-time schema and volume setup
│
├── collector/
│   └── collect.py                     # Jetstream → Parquet collector (also runs locally)
│
├── pipeline/                          # Job tasks, numbered in run order
│   ├── 00_collect_job.py              # Collect Jetstream into the volume
│   ├── 03_bronze.py                   # Auto Loader → bronze_events
│   ├── 04_silver.py                   # MERGE → silver_posts, deleted_posts
│   ├── 07_bot_accounts.py             # Five bot rules → bot_accounts
│   ├── 08_topic_input_posts.py        # Cleaned posts for topic modelling
│   ├── 10_gold_v0.py                  # Hashtags, links, daily counts, trending
│   └── 11_retention.py                # Daily 31-day trim + VACUUM
│
├── checks/                            # Data quality checks
│   ├── 02_check_landing.py            # Landing files and collector runs
│   └── 05_silver_checks.py            # Uniqueness, deletes, Bronze vs Silver
│
├── eda/                               # Exploratory analysis
│   ├── 06_eda.py                      # Volume, bots, links, hashtags, language
│   └── 09_timing_test.py              # Embedding timing + topic model prototype
│
├── app/                               # Streamlit app (Databricks App)
│   ├── app.py                         # Main application
│   ├── app.yaml                       # App command and environment
│   └── requirements.txt               # App dependencies
│
└── docs/
    ├── data_dictionary.md             # Every table and column
    ├── architecture.svg               # Pipeline diagram (source)
    ├── architecture.png               # Pipeline diagram (image)
    └── screenshots/                   # App screenshots used in this README
```

---

## Skills Demonstrated

**Data Engineering**
- Incremental streaming ingestion with Auto Loader and `availableNow` triggers
- Medallion architecture (Bronze → Silver → Gold) on Delta Lake
- Idempotent upserts and deletes with `foreachBatch` + `MERGE`
- Cursor-based replay so failed runs don't leave gaps
- Rolling 31-day retention with `replaceWhere` rewrites and `VACUUM`
- Data quality checks on landing files and Silver

**Data Cleaning & Modelling**
- Rule-based bot detection (timing regularity, repetition, volume, concentration)
- URL normalization (tracking parameters, mobile hosts, YouTube short links)
- Hashtag extraction with Unicode-aware regex and NSFW filtering
- Pre-aggregated serving tables designed around the app's questions

**Analytics & Machine Learning**
- Exploratory data analysis on tens of millions of events
- Trend scoring against each item's own baseline
- Sentence embeddings, k-means clustering and TF-IDF classifiers with Spark MLlib
- Language detection to measure tag accuracy

**Visualization**
- Interactive Streamlit dashboard with sparklines, drill-down history charts, a spike map and a weekday heatmap (Altair)
- Deployed on Databricks Apps with a SQL warehouse

---

## Limitations

- English posts only, and rankings reflect Bluesky's users, not the general public.
- Bluesky posts carry no location, so there is no geographic view.
- Links are taken from the link cards posting apps attach; links typed without a card are not counted.
- The same story from different outlets appears as separate links.

## Roadmap

- Topics in the app, once classifier coverage improves
- Group links about the same story
- Pipeline health page from `gold_run_status`
- Trend lifecycle analysis: how long trends last and how fast they fade

---

## Data Sources

- [Bluesky Jetstream](https://github.com/bluesky-social/jetstream): public JSON stream of Bluesky events over WebSocket
- [AT Protocol](https://atproto.com/): the record formats behind posts, facets, embeds and labels
- [all-MiniLM-L6-v2](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2): sentence embedding model used in the topic prototype

---

## Acknowledgments

- **Bluesky** for providing open, real-time access to the firehose through Jetstream
- **Databricks** for Free Edition, which runs the whole pipeline and app at no cost

---

## Star This Repo!

If you found this project helpful or interesting, please consider giving it a ⭐!
