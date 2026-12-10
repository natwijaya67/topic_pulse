# Topic Pulse — Data Dictionary

All tables live in `workspace.topic_pulse` (Unity Catalog, Delta). Times are UTC. Every table keeps a rolling **31-day** window.
Row counts are as of 2026-11-19. Example author IDs, record keys and post text are made up; link, hashtag and domain examples are real public values.

**Flow:** Jetstream → raw Parquet in `/Volumes/workspace/topic_pulse/raw/events/` → `bronze_events` → `silver_posts` (+ `deleted_posts`) → `bot_accounts`, `topic_input_posts`, `silver_post_hashtags`, `silver_post_links` → Gold tables → Streamlit app (`app/app.py`).

**Common definitions**

- **DID:** a Bluesky account's permanent ID, e.g. `did:plc:abcd2efgh3ijkl4mnop5qrst`. Used as the author ID everywhere.
- **rkey:** record key. `did` + `rkey` uniquely identifies a post.
- **Eligible post** (used by every table from `silver_post_hashtags` onward): an English original post (not a reply), not from an account in `bot_accounts`, and not carrying an NSFW hashtag.
- **Unique authors:** count of distinct DIDs. Used for all rankings, so one account posting many times counts once.

---

## Bronze

### `bronze_events`

Every Jetstream event exactly as collected, parsed into columns, with the original JSON kept for reparsing.

- **Grain:** one row per Jetstream event
- **Built by:** `pipeline/03_bronze.py` (Auto Loader, append-only, every 30 min)
- **Partitioned by:** `event_date`
- **Rows:** 65,829,280

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `did` | Account that produced the event. | `STRING` | No | `did:plc:` + 24 characters, or `did:web:…` | `did:plc:abcd2efgh3ijkl4mnop5qrst` |
| `rkey` | Record key of the post the event is about. | `STRING` | Yes | 13-character record key; null for `identity` and `account` events | `3mz7abcdefg2k` |
| `kind` | Type of Jetstream event. | `STRING` | No | `commit`, `identity`, `account` | `commit` |
| `operation` | What happened to the record. | `STRING` | Yes | `create`, `update`, `delete`; null when `kind` ≠ `commit` | `create` |
| `time_us` | Jetstream event time in microseconds since the Unix epoch. Also used as the collector's resume cursor. | `BIGINT` | No | 16-digit integer | `1793316294663905` |
| `event_ts` | `time_us` as a timestamp. The project's source of truth for when a post happened. | `TIMESTAMP` | No | UTC | `2026-10-29 23:24:54.663905` |
| `event_date` | Date of `event_ts`. Partition column. | `DATE` | No | UTC date | `2026-10-29` |
| `created_at` | Time the posting app says the post was written. Set by the client, so it can be wrong or backdated. | `TIMESTAMP` | Yes | Null on deletes, non-post events and unparseable values | `2026-10-29 23:25:04.097` |
| `text` | Post text. | `STRING` | Yes | Up to Bluesky's 300-character limit; null on deletes and non-post events | `Watching the game tonight, who else is in? #nba` |
| `langs` | Languages the posting app tagged on the post. | `ARRAY<STRING>` | Yes | BCP-47 codes | `['en']` |
| `tags` | Hashtags from the post's tag facets and `tags` field, lowercased and deduplicated, without `#`. | `ARRAY<STRING>` | No | Empty array when none | `['nowplaying', '6music']` |
| `reply_parent_uri` | Post this post replies to. | `STRING` | Yes | `at://<did>/app.bsky.feed.post/<rkey>`; null if not a reply | `at://did:plc:…/app.bsky.feed.post/3mz7…` |
| `reply_root_uri` | First post of the thread this reply belongs to. | `STRING` | Yes | AT URI; null if not a reply | `at://did:plc:…/app.bsky.feed.post/3my2…` |
| `embed_type` | Kind of media or card attached to the post. | `STRING` | Yes | `app.bsky.embed.images`, `.video`, `.external`, `.record`, `.recordWithMedia`; null if none | `app.bsky.embed.external` |
| `link_url` | URL of the link card. | `STRING` | Yes | Full URL; only set when `embed_type` = `app.bsky.embed.external` | `https://www.youtube.com/watch?v=jN85IRAfT-k` |
| `link_title` | Title of the link card, fetched by the posting app. | `STRING` | Yes | Null when no link card | `Why vote? (with Saad Amer and Alma Couverthie)` |
| `link_description` | Description of the link card. | `STRING` | Yes | Null when no link card; can be empty | `YouTube video by Brennan Center for Justice` |
| `quote_uri` | Post being quoted. | `STRING` | Yes | AT URI; null if not a quote post | `at://did:plc:…/app.bsky.feed.post/3mz4…` |
| `self_labels` | Content warnings the author applied to the post. | `ARRAY<STRING>` | Yes | e.g. `porn`, `sexual`, `nudity`, `graphic-media` | `['nudity']` |
| `raw` | Full original Jetstream event as JSON. Kept so new fields can be parsed later without recollecting. | `STRING` | No | JSON | `{"did":"did:plc:…","time_us":…}` |
| `source_file` | Raw Parquet file the row was loaded from. | `STRING` | No | Volume path | `/Volumes/workspace/topic_pulse/raw/events/events_1793316283….parquet` |
| `ingested_at` | When the row was written to Bronze. | `TIMESTAMP` | No | UTC | `2026-10-30 23:51:39.309` |

---

## Silver

### `silver_posts`

Clean, deduplicated English posts, with deleted posts removed. The main table everything else is built from.

- **Grain:** one row per post (`did` + `rkey`)
- **Built by:** `pipeline/04_silver.py` (streaming `foreachBatch` + `MERGE`, every 30 min)
- **Partitioned by:** `event_date`
- **Rows:** 33,413,842
- **Rules:** `create` events tagged `en` with non-empty text; deduplicated on `did` + `rkey`; posts deleted later are removed; posts self-labelled `porn`, `sexual`, `nudity` or `graphic-media` are dropped. Replies are kept here and filtered later.

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `did` | Author of the post. Part of the key. | `STRING` | No | DID | `did:plc:abcd2efgh3ijkl4mnop5qrst` |
| `rkey` | Record key. Part of the key. | `STRING` | No | 13-character record key | `3mz7abcdefg2k` |
| `post_uri` | AT Protocol address of the post. | `STRING` | No | `at://<did>/app.bsky.feed.post/<rkey>` | `at://did:plc:…/app.bsky.feed.post/3mz7abcdefg2k` |
| `post_url` | Web link to the post. | `STRING` | No | `https://bsky.app/profile/<did>/post/<rkey>` | `https://bsky.app/profile/did:plc:…/post/3mz7abcdefg2k` |
| `event_ts` | When Jetstream saw the post. | `TIMESTAMP` | No | UTC | `2026-11-01 01:43:00.786888` |
| `event_date` | Date of `event_ts`. Partition column; used for all daily counts and retention. | `DATE` | No | UTC date | `2026-11-01` |
| `hour` | Hour of `event_ts`. Used by the bot rules. | `INT` | No | 0–23 (UTC) | `1` |
| `created_at` | Time the posting app says the post was written. Kept for reference; not used downstream. | `TIMESTAMP` | Yes | UTC; client-set | `2026-11-01 01:54:27.881` |
| `text` | Post text. | `STRING` | No | Non-empty | `Watching the game tonight, who else is in? #nba` |
| `text_len` | Length of the trimmed text in characters. | `INT` | No | ≥ 1 | `47` |
| `langs` | Languages tagged by the posting app. Always contains `en`. | `ARRAY<STRING>` | No | BCP-47 codes | `['en', 'de']` |
| `tags` | Hashtags from facets and the `tags` field, lowercased, without `#`. | `ARRAY<STRING>` | No | Empty array when none | `['wnba']` |
| `is_reply` | Whether the post is a reply. | `BOOLEAN` | No | `true`, `false` | `false` |
| `reply_parent_uri` | Post this post replies to. | `STRING` | Yes | AT URI; null when `is_reply` = false | `at://did:plc:…/app.bsky.feed.post/3mz…` |
| `reply_root_uri` | First post of the thread. | `STRING` | Yes | AT URI; null when `is_reply` = false | `at://did:plc:…/app.bsky.feed.post/3mz…` |
| `embed_type` | Kind of media or card attached. | `STRING` | Yes | See `bronze_events.embed_type` | `app.bsky.embed.images` |
| `link_url` | URL of the link card. | `STRING` | Yes | Full URL; only for link cards | `https://bonusdamage.com/games/the-witcher-3-wild-hunt/` |
| `link_title` | Title of the link card. | `STRING` | Yes | Null when no link card | `Game of the Day: The Witcher 3: Wild Hunt` |
| `link_description` | Description of the link card. | `STRING` | Yes | Null when no link card | `An open-world action role-playing game…` |
| `quote_uri` | Post being quoted. | `STRING` | Yes | AT URI; null if not a quote post | `at://did:plc:…/app.bsky.feed.post/3mz…` |
| `ingested_at` | When the row was written to Bronze. | `TIMESTAMP` | No | UTC | `2026-11-01 01:38:23.939` |

### `deleted_posts`

Every post deletion seen, so a delete removes the post from `silver_posts` and blocks it from being re-added if the create arrives late.

- **Grain:** one row per deleted post (`did` + `rkey`)
- **Built by:** `pipeline/04_silver.py` (`MERGE`, every 30 min)
- **Rows:** 4,101,582

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `did` | Author of the deleted post. Part of the key. | `STRING` | No | DID | `did:plc:abcd2efgh3ijkl4mnop5qrst` |
| `rkey` | Record key of the deleted post. Part of the key. | `STRING` | No | 13-character record key | `3n2oabcdefg2u` |
| `event_ts` | When Jetstream saw the delete. Used for retention. | `TIMESTAMP` | No | UTC | `2026-11-19 21:05:46.654075` |
| `ingested_at` | When the delete was written to Bronze. | `TIMESTAMP` | No | UTC | `2026-11-19 20:08:16.855` |

### `bot_accounts`

Accounts flagged as automated by at least one of five rules. Their posts are excluded from topic inputs and all Gold tables.

- **Grain:** one row per flagged account
- **Built by:** `pipeline/07_bot_accounts.py` (full overwrite from `silver_posts`)
- **Rows:** 617

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `did` | Flagged account. Key. | `STRING` | No | DID | `did:plc:abcd2efgh3ijkl4mnop5qrst` |
| `posts` | Posts by the account in `silver_posts`. | `BIGINT` | No | ≥ 1 | `263` |
| `posts_per_day` | `posts` ÷ days the account was active. | `DOUBLE` | No | ≥ 0, 1 decimal | `57.9` |
| `active_hours` | Number of distinct hours of the day (UTC) the account posted in. | `BIGINT` | No | 1–24 | `24` |
| `pct_unique_text` | Distinct post texts as a percentage of all its posts. Low = repeats itself. | `DOUBLE` | No | 0–100, 1 decimal | `46.6` |
| `gap_cv` | Coefficient of variation (std ÷ mean) of the seconds between consecutive posts. Low = posts on a fixed timer. | `DOUBLE` | Yes | ≥ 0; only computed for accounts with ≥ 100 posts/day, null otherwise | `0.31` |
| `rule_clockwork` | Posts around the clock on a fixed timer: `active_hours` ≥ 23, `gap_cv` < 0.5 and `posts_per_day` ≥ 100. | `BOOLEAN` | No | `true`, `false` | `false` |
| `rule_repetitive` | High volume of mostly repeated text: `posts_per_day` ≥ 100 and `pct_unique_text` < 30. | `BOOLEAN` | No | `true`, `false` | `false` |
| `rule_extreme` | Extreme volume: `posts_per_day` ≥ 500. | `BOOLEAN` | No | `true`, `false` | `false` |
| `rule_concentration` | Posts ≥ 20 times to a domain or hashtag that only a few accounts dominate (≥ 500 posts and ≥ 50 posts per account). | `BOOLEAN` | No | `true`, `false` | `true` |
| `rule_same_text` | Posted the exact same text ≥ 50 times. | `BOOLEAN` | No | `true`, `false` | `false` |
| `flagged_at` | When this version of the table was built. | `TIMESTAMP` | No | UTC | `2026-11-04 01:34:14.789` |

### `topic_input_posts`

Posts suitable for topic modelling, with text cleaned and prepared for embedding.

- **Grain:** one row per post (`did` + `rkey`)
- **Built by:** `pipeline/08_topic_input_posts.py` (full overwrite from `silver_posts`)
- **Partitioned by:** `event_date`
- **Rows:** 3,291,881
- **Rules:** originals only (no replies), no bot accounts, no `#nsfw`, at least 20 characters after removing URLs and mentions, and at least half of the letters in Latin script.

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `did` | Author. Part of the key. | `STRING` | No | DID | `did:plc:abcd2efgh3ijkl4mnop5qrst` |
| `rkey` | Record key. Part of the key. | `STRING` | No | 13-character record key | `3mzbabcdefg22` |
| `post_uri` | AT Protocol address of the post. | `STRING` | No | AT URI | `at://did:plc:…/app.bsky.feed.post/3mzbabcdefg22` |
| `post_url` | Web link to the post. | `STRING` | No | bsky.app URL | `https://bsky.app/profile/did:plc:…/post/3mzbabcdefg22` |
| `event_ts` | When Jetstream saw the post. | `TIMESTAMP` | No | UTC | `2026-11-01 23:54:47.487` |
| `event_date` | Date of `event_ts`. Partition column. | `DATE` | No | UTC date | `2026-11-01` |
| `hour` | Hour of `event_ts`. | `INT` | No | 0–23 (UTC) | `23` |
| `text` | Original post text. | `STRING` | No | Non-empty | `Big win for the youth academy tonight #mls` |
| `clean` | `text` with URLs and @mentions removed and whitespace trimmed. | `STRING` | No | ≥ 20 characters | `Big win for the youth academy tonight #mls` |
| `embed_text` | Text sent to the embedding model and classifier: `clean`, then link title and description when present, joined by ` — `. | `STRING` | No | ≥ 20 characters | `Big win for the youth academy tonight #mls` |
| `tags` | Hashtags, lowercased, without `#`. | `ARRAY<STRING>` | No | Empty array when none | `['rbny', 'mls']` |
| `embed_type` | Kind of media or card attached. | `STRING` | Yes | See `bronze_events.embed_type` | `app.bsky.embed.external` |
| `link_url` | URL of the link card. | `STRING` | Yes | Full URL | `https://youtube.com/shorts/s9bOikWUsf0` |
| `link_title` | Title of the link card. | `STRING` | Yes | Null when no link card | `Instagram` |
| `link_description` | Description of the link card. | `STRING` | Yes | Null when no link card; can be empty | `YouTube video by …` |
| `quote_uri` | Post being quoted. | `STRING` | Yes | AT URI | `at://did:plc:…/app.bsky.feed.post/3mz…` |

### `silver_post_hashtags`

Hashtags used by eligible posts, one row per hashtag per post. Feeds the hashtag Gold tables and trending.

- **Grain:** one row per post per hashtag
- **Built by:** `pipeline/10_gold_v0.py` (rewrites the last 31 days each run)
- **Rows:** 6,234,117
- **Rules:** hashtags come from the post text (regex) and the `tags` field, lowercased, 1–64 characters; posts with any NSFW hashtag are dropped entirely.

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `did` | Author of the post. | `STRING` | No | DID | `did:plc:abcd2efgh3ijkl4mnop5qrst` |
| `rkey` | Record key of the post. | `STRING` | No | 13-character record key | `3n24abcdefgz2` |
| `post_date` | `event_date` of the post. | `DATE` | No | UTC date | `2026-11-12` |
| `hashtag` | One hashtag from the post. | `STRING` | No | Lowercase, no `#`, 1–64 characters | `icecast` |

### `silver_post_links`

Link cards on eligible posts, with URLs normalized so the same page shared in different ways counts once.

- **Grain:** one row per post per normalized URL
- **Built by:** `pipeline/10_gold_v0.py` (rewrites the last 31 days each run)
- **Rows:** 2,330,102
- **Rules:** scheme, `www.`/`m.`/`mobile.`/`amp.`, tracking parameters, fragments and trailing slashes removed; YouTube short and `youtu.be` links mapped to `youtube.com/watch?v=…`; Bluesky links and GIF hosts excluded.

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `did` | Author of the post. | `STRING` | No | DID | `did:plc:abcd2efgh3ijkl4mnop5qrst` |
| `rkey` | Record key of the post. | `STRING` | No | 13-character record key | `3mz2abcdefg2g` |
| `post_date` | `event_date` of the post. | `DATE` | No | UTC date | `2026-10-30` |
| `url_norm` | Normalized URL: host + path + sorted kept query parameters, no scheme. | `STRING` | No | `host/path?params` | `youtube.com/watch?v=BPOVYPrDVfI` |
| `domain` | Host of `url_norm`. | `STRING` | No | Lowercase host, prefixes removed | `nbcnews.com` |
| `link_title` | Title of the link card. | `STRING` | Yes | Null or empty titles stored as null | `The Nike Air Raid Started With a Sticky Note` |

---

## Gold

### `gold_hashtag_daily`

Daily usage of each hashtag. Used for the app's sparklines, history charts, spike map and weekday heatmap.

- **Grain:** one row per day per hashtag
- **Built by:** `pipeline/10_gold_v0.py` (from `silver_post_hashtags`; rewrites the last 31 days each run)
- **Rows:** 1,568,633

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `post_date` | Day. Part of the key. | `DATE` | No | UTC date | `2026-11-18` |
| `hashtag` | Hashtag. Part of the key. | `STRING` | No | Lowercase, no `#` | `hegseth` |
| `post_count` | Eligible posts using the hashtag that day. | `BIGINT` | No | ≥ 1 | `79` |
| `unique_authors` | Distinct accounts using the hashtag that day. | `BIGINT` | No | 1 to `post_count` | `53` |

### `gold_link_daily`

Daily sharing of each normalized link. Used for the app's sparklines, history charts and spike map.

- **Grain:** one row per day per normalized URL
- **Built by:** `pipeline/10_gold_v0.py` (from `silver_post_links`; rewrites the last 31 days each run)
- **Rows:** 1,791,789

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `post_date` | Day. Part of the key. | `DATE` | No | UTC date | `2026-11-18` |
| `url_norm` | Normalized URL. Part of the key. | `STRING` | No | `host/path?params` | `youtube.com/watch?v=0TNENgmsQEY` |
| `domain` | Host of the URL. | `STRING` | No | Lowercase host | `youtube.com` |
| `link_title` | Most common link-card title for this URL that day. | `STRING` | Yes | Null when no card had a title | `Keisha Waites brings former opponent onto her team` |
| `post_count` | Eligible posts sharing the URL that day. | `BIGINT` | No | ≥ 1 | `49` |
| `unique_authors` | Distinct accounts sharing the URL that day. | `BIGINT` | No | 1 to `post_count` | `48` |

### `gold_domain_daily`

Daily sharing per website. Counted from post-level links, so an author sharing several pages from one site counts once. Used for the app's sparklines, history charts and spike map.

- **Grain:** one row per day per domain
- **Built by:** `pipeline/10_gold_v0.py` (from `silver_post_links`; rewrites the last 31 days each run)
- **Rows:** 321,183

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `post_date` | Day. Part of the key. | `DATE` | No | UTC date | `2026-11-18` |
| `domain` | Website. Part of the key. | `STRING` | No | Lowercase host | `cnn.com` |
| `post_count` | Eligible posts linking to the domain that day. | `BIGINT` | No | ≥ 1 | `84` |
| `unique_authors` | Distinct accounts linking to the domain that day. | `BIGINT` | No | 1 to `post_count` | `79` |
| `distinct_links` | Distinct normalized URLs from the domain that day. | `BIGINT` | No | 1 to `post_count` | `37` |

### `gold_daily_totals`

Daily totals of eligible posts. Used for the app header.

- **Grain:** one row per day
- **Built by:** `pipeline/10_gold_v0.py` (rewrites the last 31 days each run)
- **Rows:** 19 (the most recent day is partial until it ends)

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `post_date` | Day. Key. | `DATE` | No | UTC date | `2026-11-18` |
| `total_posts` | Eligible posts that day. | `BIGINT` | No | ≥ 0 | `754552` |
| `unique_authors` | Distinct accounts with an eligible post that day. | `BIGINT` | No | ≤ `total_posts` | `233106` |
| `posts_with_tags` | Eligible posts with at least one hashtag. | `BIGINT` | No | ≤ `total_posts` | `135335` |
| `posts_with_links` | Eligible posts with a link card, excluding Bluesky links. | `BIGINT` | No | ≤ `total_posts` | `156325` |

### `gold_trending`

The ranked lists the app shows: top 50 per window per kind. Replaced in full on every run.

- **Grain:** one row per window per kind per ranked item (up to 450 rows)
- **Built by:** `pipeline/10_gold_v0.py` (from `silver_post_hashtags` and `silver_post_links`)
- **Rows:** 450
- **Score:** `(current_authors + 10) ÷ (baseline_authors + 10)` for `day` and `week`; `current_authors` for `month`. Items below the author floor (20 day, 50 week, 100 month) are excluded.

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `kind` | What is being ranked. | `STRING` | No | `hashtag`, `link`, `domain` | `link` |
| `key` | The ranked item: hashtag, normalized URL or domain. | `STRING` | No | Matches `hashtag`, `url_norm` or `domain` | `action.consumerreports.org` |
| `title` | Most common link-card title. | `STRING` | Yes | Set only when `kind` = `link` | `Mary Peltola Flips Alaska Senate Seat for Democrats` |
| `window` | Time window of the ranking. | `STRING` | No | `day` (as-of date), `week` (last 7 days), `month` (last 31 days) | `day` |
| `current_authors` | Distinct authors in the window. | `BIGINT` | No | ≥ author floor for the window | `4449` |
| `baseline_authors` | Usual level: for `day`, average daily authors over the previous 7 days; for `week`, distinct authors in the 7 days before. | `DOUBLE` | Yes | ≥ 0; null when `window` = `month` | `6.14` |
| `score` | How far above normal the item is (`day`, `week`), or its size (`month`). | `DOUBLE` | No | > 0 | `14.97` |
| `rank` | Position within its window and kind; ties broken by `current_authors`. | `INT` | No | 1–50 | `1` |
| `as_of_date` | Last complete day included. | `DATE` | No | UTC date, yesterday at build time | `2026-11-18` |
| `computed_at` | When the table was built. | `TIMESTAMP` | No | UTC | `2026-11-19 21:41:59.208` |

### `gold_run_status`

A log of Gold runs. The app's "Pipeline updated" metric reads the latest `run_ts`, which also makes a stalled pipeline easy to spot.

- **Grain:** one row per run of `pipeline/10_gold_v0.py`
- **Built by:** `pipeline/10_gold_v0.py` (append)
- **Rows:** 324

| Column Name | Description | Data Type | Nullable | Allowed Values / Format | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `run_ts` | When the run finished. Key. | `TIMESTAMP` | No | UTC | `2026-11-12 11:11:51.560` |
| `max_event_ts` | Latest `event_ts` in `silver_posts` at run time. Shows how fresh the data was. | `TIMESTAMP` | No | UTC | `2026-11-12 10:37:36.365` |
| `trending_rows` | Rows written to `gold_trending` by the run. | `INT` | No | 0–450 | `450` |
