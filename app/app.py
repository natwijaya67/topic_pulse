import os
import re
from datetime import timedelta
from urllib.parse import quote

import altair as alt
import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

SCHEMA = os.getenv("TOPIC_PULSE_SCHEMA", "workspace.topic_pulse")
CACHE_TTL = 1800  # seconds; matches the 30-minute pipeline
SPARK_DAYS = 14
K = 10            # same smoothing constant as the pipeline

KINDS = {
    "hashtag": {"tab": "Hashtags", "table": "gold_hashtag_daily", "col": "hashtag", "noun": "Hashtag"},
    "link":    {"tab": "Links",    "table": "gold_link_daily",    "col": "url_norm", "noun": "Headline"},
    "domain":  {"tab": "Domains",  "table": "gold_domain_daily",  "col": "domain",   "noun": "Domain"},
}
WINDOWS = {"day": "Last day", "week": "Last 7 days", "month": "Last 31 days"}
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

st.set_page_config(page_title="Topic Pulse", page_icon="📈", layout="wide")
cfg = Config()


# ======================= data access =======================
def _connect():
    warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID")
    if not warehouse_id:
        st.error("DATABRICKS_WAREHOUSE_ID is not set. Add a SQL warehouse resource to the app.")
        st.stop()
    return sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        credentials_provider=lambda: cfg.authenticate,
    )


@st.cache_data(ttl=CACHE_TTL, show_spinner=False)
def query(q: str, params: dict | None = None) -> pd.DataFrame:
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(q, params or {})
        return cur.fetchall_arrow().to_pandas()


def load_header():
    status = query(f"SELECT max(run_ts) AS run_ts FROM {SCHEMA}.gold_run_status").iloc[0]
    as_of = pd.to_datetime(query(f"SELECT max(as_of_date) AS d FROM {SCHEMA}.gold_trending")["d"].iloc[0]).date()
    totals = query(f"SELECT * FROM {SCHEMA}.gold_daily_totals WHERE post_date = DATE(:d)", {"d": str(as_of)})
    return status, as_of, (totals.iloc[0] if len(totals) else None)


def load_trending() -> pd.DataFrame:
    return query(
        f"""
        SELECT `window`, kind, key, title, current_authors, baseline_authors, score, rank
        FROM {SCHEMA}.gold_trending
        ORDER BY `window`, kind, rank
        """
    )


def load_sparks(kind: str, as_of) -> dict:
    k = KINDS[kind]
    df = query(
        f"""
        SELECT {k['col']} AS key, post_date, unique_authors
        FROM {SCHEMA}.{k['table']}
        WHERE post_date BETWEEN date_sub(DATE(:d), {SPARK_DAYS - 1}) AND DATE(:d)
          AND {k['col']} IN (SELECT key FROM {SCHEMA}.gold_trending WHERE kind = :k)
        """,
        {"d": str(as_of), "k": kind},
    )
    if df.empty:
        return {}
    df["post_date"] = pd.to_datetime(df["post_date"]).dt.date
    dates = [as_of - timedelta(days=i) for i in range(SPARK_DAYS - 1, -1, -1)]
    wide = (
        df.pivot_table(index="key", columns="post_date", values="unique_authors", aggfunc="sum")
        .reindex(columns=dates).fillna(0).astype(int)
    )
    return {key: row.tolist() for key, row in wide.iterrows()}


def load_history(kind: str, key: str) -> pd.DataFrame:
    k = KINDS[kind]
    df = query(
        f"""
        SELECT post_date, unique_authors, post_count
        FROM {SCHEMA}.{k['table']}
        WHERE {k['col']} = :key
        ORDER BY post_date
        """,
        {"key": key},
    )
    df["post_date"] = pd.to_datetime(df["post_date"])
    return df.rename(columns={"unique_authors": "Unique authors", "post_count": "Posts"})


def load_spike_points(kind: str, as_of, min_authors: int) -> pd.DataFrame:
    """Every key above the floor yesterday, with its usual daily level — not just the top 50."""
    k = KINDS[kind]
    title_col = "link_title" if kind == "link" else "CAST(NULL AS STRING)"
    df = query(
        f"""
        WITH d AS (
            SELECT {k['col']} AS key, post_date, unique_authors, {title_col} AS title
            FROM {SCHEMA}.{k['table']}
            WHERE post_date BETWEEN date_sub(DATE(:d), 7) AND DATE(:d)
        )
        SELECT key,
               max_by(title, unique_authors) AS title,
               sum(CASE WHEN post_date = DATE(:d) THEN unique_authors ELSE 0 END) AS current_authors,
                CAST(sum(CASE WHEN post_date < DATE(:d) THEN unique_authors ELSE 0 END) AS DOUBLE) / 7 AS baseline_authors
        FROM d
        GROUP BY key
        HAVING current_authors >= :m
        """,
        {"d": str(as_of), "m": min_authors},
    )
    if df.empty:
        return df
    df["current_authors"] = df["current_authors"].astype("int64")
    df["baseline_authors"] = df["baseline_authors"].astype("float64")
    df["score"] = (df["current_authors"] + K) / (df["baseline_authors"] + K)
    keep = set(df.nlargest(300, "current_authors")["key"]) | set(df.nlargest(100, "score")["key"])
    return df[df["key"].isin(keep)].copy()


def load_weekday(as_of, n_tags: int) -> tuple[pd.DataFrame, int]:
    dates = query(
        f"""
        SELECT post_date FROM {SCHEMA}.gold_daily_totals
        WHERE post_date BETWEEN date_sub(DATE(:d), 27) AND DATE(:d)
        """,
        {"d": str(as_of)},
    )
    df = query(
        f"""
        WITH d AS (
            SELECT hashtag AS key, post_date, unique_authors
            FROM {SCHEMA}.gold_hashtag_daily
            WHERE post_date BETWEEN date_sub(DATE(:d), 27) AND DATE(:d)
        ),
        top AS (
            SELECT key FROM d GROUP BY key ORDER BY sum(unique_authors) DESC LIMIT {int(n_tags)}
        )
        SELECT d.key, d.post_date, d.unique_authors FROM d JOIN top USING (key)
        """,
        {"d": str(as_of)},
    )
    all_dates = pd.to_datetime(dates["post_date"]).sort_values()
    if df.empty or len(all_dates) < 7:
        return pd.DataFrame(), len(all_dates)

    df["post_date"] = pd.to_datetime(df["post_date"])
    wide = df.pivot_table(index="key", columns="post_date", values="unique_authors", aggfunc="sum")
    wide = wide.reindex(columns=all_dates).fillna(0)

    long = wide.stack().rename("authors").reset_index()
    long["weekday"] = long["post_date"].dt.day_name().str[:3]
    avg = long.groupby(["key", "weekday"], as_index=False)["authors"].mean()
    avg["share"] = avg["authors"] / avg.groupby("key")["authors"].transform("sum")
    peak = avg.loc[avg.groupby("key")["share"].idxmax(), ["key", "weekday", "share"]]
    peak = peak.rename(columns={"weekday": "peak_day", "share": "peak_share"})
    avg = avg.merge(peak, on="key")
    return avg, len(all_dates)


# ======================= helpers =======================
def ago(ts) -> str:
    if ts is None or pd.isna(ts):
        return "never"
    ts = pd.Timestamp(ts)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    mins = int((pd.Timestamp.now(tz="UTC") - ts).total_seconds() // 60)
    if mins < 60:
        return f"{mins} min ago"
    if mins < 60 * 48:
        return f"{mins // 60} h ago"
    return f"{mins // 1440} days ago"


def label_and_url(kind: str, key: str, title) -> tuple[str, str]:
    if kind == "hashtag":
        return f"#{key}", f"https://bsky.app/hashtag/{quote(key)}"
    if kind == "link":
        return (title if isinstance(title, str) and title.strip() else key), f"https://{key}"
    return key, f"https://{key}"


def squash(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", s.lower())


# ======================= sections =======================
def render_top_cards(trending: pd.DataFrame):
    day = trending[trending["window"] == "day"]
    links = day[day["kind"] == "link"].sort_values("rank")
    tags = day[day["kind"] == "hashtag"].sort_values("rank")

    left, right = st.columns([2, 1])

    with left, st.container(border=True):
        st.caption("TOP STORY YESTERDAY")
        if links.empty:
            st.write("No trending links yet.")
        else:
            top = links.iloc[0]
            label, url = label_and_url("link", top["key"], top["title"])
            title_sq = squash(label)
            match = next((t for t in tags["key"].head(25) if len(t) >= 4 and t in title_sq), None)
            st.markdown(f"#### [{label}]({url})")
            bits = [top["key"].split("/")[0], f"{int(top['current_authors']):,} authors", f"×{top['score']:.1f} vs normal"]
            if match:
                bits.append(f"#{match}")
            st.caption(" · ".join(bits))

    with right, st.container(border=True):
        st.caption("TOP BREAKOUT HASHTAG")
        if tags.empty:
            st.write("No trending hashtags yet.")
        else:
            t = tags.iloc[0]
            label, url = label_and_url("hashtag", t["key"], None)
            st.markdown(f"#### [{label}]({url})")
            st.caption(f"{int(t['current_authors']):,} authors · ×{t['score']:.1f} vs normal")


def render_list(kind: str, window: str, trending: pd.DataFrame, sparks: dict):
    df = trending[(trending["window"] == window) & (trending["kind"] == kind)].copy()
    if df.empty:
        st.info("Nothing above the minimum author count for this window yet.")
        return

    df[["label", "url"]] = df.apply(lambda r: pd.Series(label_and_url(kind, r["key"], r["title"])), axis=1)
    df["trend"] = df["key"].map(lambda k: sparks.get(k, [0] * SPARK_DAYS))
    cols = ["rank", "label", "url", "current_authors"]
    if kind == "link":
        df["domain"] = df["key"].str.split("/").str[0]
        cols.insert(3, "domain")
    if window != "month":
        cols.append("score")
    cols.append("trend")

    event = st.dataframe(
        df[cols],
        hide_index=True,
        width="stretch",
        on_select="rerun",
        selection_mode="single-row",
        key=f"tbl_{window}_{kind}",
        column_config={
            "rank": st.column_config.NumberColumn("#", width="small"),
            "label": st.column_config.TextColumn(KINDS[kind]["noun"], width="large"),
            "url": st.column_config.LinkColumn("Open", display_text="↗", width="small"),
            "domain": st.column_config.TextColumn("Source", width="medium"),
            "current_authors": st.column_config.NumberColumn("Authors", format="%d"),
            "score": st.column_config.NumberColumn("vs normal", format="×%.1f",
                                                   help="Authors now ÷ this item's usual level (smoothed)"),
            "trend": st.column_config.LineChartColumn(f"Last {SPARK_DAYS} days", y_min=0),
        },
    )

    rows = event.selection.rows if event and event.selection else []
    if rows:
        row = df.iloc[rows[0]]
        st.markdown(f"**{row['label']}** — daily activity over the full window")
        hist = load_history(kind, row["key"])
        if hist.empty:
            st.caption("No daily history found.")
        else:
            st.line_chart(hist.set_index("post_date")[["Unique authors", "Posts"]])
    else:
        st.caption("Select a row to see its daily history.")


def render_spike_map(as_of):
    st.subheader("Spike map")
    st.caption("Each dot is one item seen yesterday. Right = big every day. Up = far above its own normal.")

    c1, c2 = st.columns([2, 1])
    kind = c1.segmented_control("Show", options=list(KINDS), format_func=lambda k: KINDS[k]["tab"],
                                default="hashtag", key="spike_kind") or "hashtag"
    min_authors = c2.number_input("Min authors yesterday", min_value=5, max_value=500, value=20, step=5)

    df = load_spike_points(kind, as_of, int(min_authors))
    if df.empty:
        st.info("Not enough data yet.")
        return

    df["usual"] = df["baseline_authors"].clip(lower=1)
    df["label"] = [label_and_url(kind, k, t)[0] for k, t in zip(df["key"], df["title"])]
    df["label_short"] = df["label"].str.slice(0, 40)
    evergreen_cut = df["usual"].quantile(0.9)
    df["group"] = "Steady"
    df.loc[df["usual"] >= evergreen_cut, "group"] = "Evergreen"
    df.loc[df["score"] >= 2, "group"] = "Spiking"
    show = set(df.nlargest(10, "score")["key"]) | set(df.nlargest(6, "current_authors")["key"])
    df["show"] = df["key"].isin(show)

    base = alt.Chart(df).encode(
        x=alt.X("usual:Q", scale=alt.Scale(type="log"), title="Usual daily authors (previous 7 days, log)"),
        y=alt.Y("score:Q", scale=alt.Scale(type="log"), title="× normal (log)"),
    )
    points = base.mark_circle(opacity=0.65, stroke="white", strokeWidth=0.5).encode(
        size=alt.Size("current_authors:Q", title="Authors yesterday", scale=alt.Scale(range=[20, 900])),
        color=alt.Color(
            "group:N", title=None,
            scale=alt.Scale(domain=["Spiking", "Evergreen", "Steady"], range=["#e4572e", "#2e86ab", "#b8b8b8"]),
        ),
        tooltip=[
            alt.Tooltip("label:N", title="Item"),
            alt.Tooltip("current_authors:Q", title="Authors yesterday", format=","),
            alt.Tooltip("baseline_authors:Q", title="Usual per day", format=",.0f"),
            alt.Tooltip("score:Q", title="× normal", format=".1f"),
        ],
    )
    normal = alt.Chart(pd.DataFrame({"y": [1]})).mark_rule(strokeDash=[4, 4], color="gray").encode(y="y:Q")
    labels = base.transform_filter(alt.datum.show).mark_text(align="left", dx=7, dy=-7, fontSize=11).encode(
        text="label_short:N"
    )
    st.altair_chart((points + normal + labels).properties(height=500).interactive(), width="stretch")
    st.caption("Dashed line = normal (×1). Top left: breakout news from nowhere. "
               "Bottom right: big communities posting as usual.")


def render_weekday_heatmap(as_of):
    st.subheader("Weekly rhythms")
    st.caption("Share of each hashtag's weekly activity that falls on each weekday. "
               "An even row is an everyday tag; one dark cell is a weekly ritual.")

    n = st.slider("Hashtags to include", min_value=20, max_value=60, value=35, step=5)
    avg, n_days = load_weekday(as_of, n)
    if avg.empty:
        st.info(f"Needs at least 7 days of data; {n_days} so far.")
        return

    order = (avg[["key", "peak_share"]].drop_duplicates()
             .sort_values("peak_share", ascending=False)["key"].map(lambda k: f"#{k}").tolist())
    avg["tag"] = "#" + avg["key"]

    chart = alt.Chart(avg).mark_rect().encode(
        x=alt.X("weekday:N", sort=WEEKDAYS, title=None, axis=alt.Axis(orient="top", labelAngle=0)),
        y=alt.Y("tag:N", sort=order, title=None),
        color=alt.Color("share:Q", title="Share of week", scale=alt.Scale(scheme="blues", domain=[0, 0.5], clamp=True),
                        legend=alt.Legend(format=".0%")),
        tooltip=[
            alt.Tooltip("tag:N", title="Hashtag"),
            alt.Tooltip("weekday:N", title="Day"),
            alt.Tooltip("authors:Q", title="Avg authors", format=",.0f"),
            alt.Tooltip("share:Q", title="Share of week", format=".0%"),
        ],
    ).properties(height=max(18 * len(order), 200))
    st.altair_chart(chart, width="stretch")
    weeks = n_days / 7
    st.caption(f"Averaged over {n_days} days (~{weeks:.0f} week{'s' if weeks >= 1.5 else ''}). "
               "Sorted by how concentrated each tag is on its busiest day.")


def render_about():
    st.markdown(
        """
- **Source:** the Bluesky Jetstream firehose, collected every 30 minutes into Databricks (Free Edition).
- **Included:** English original posts (no replies) from the last 31 days.
- **Removed:** accounts flagged by bot rules, posts with sensitive self-labels, and posts carrying NSFW tags.
- **Counting:** everything is ranked by *unique authors*, so one account posting a tag 50 times counts once.
- **Score:** `(authors now + 10) ÷ (usual authors + 10)`. The +10 stops tiny tags from producing huge ratios.
- **Windows:** Day compares yesterday with the average of the previous 7 days. Week compares the last 7 days
  with the 7 before. Month has no earlier month to compare against, so it is ranked by size ("Most used").
- **Days** are UTC; "Last day" is the most recent complete day.
- Rankings reflect Bluesky's English-language users, not the general public.
        """
    )


# ======================= page =======================
st.title("Topic Pulse")
st.caption("What English-language Bluesky is talking about — hashtags, links and sources.")

try:
    status, as_of, totals = load_header()
    trending = load_trending()
except Exception as e:  # noqa: BLE001
    st.error(f"Could not read the Gold tables in `{SCHEMA}`: {e}")
    st.stop()

m1, m2, m3, m4 = st.columns(4)
m1.metric("Data through", as_of.strftime("%b %d, %Y"))
m2.metric("Posts that day", f"{int(totals['total_posts']):,}" if totals is not None else "—")
m3.metric("Authors that day", f"{int(totals['unique_authors']):,}" if totals is not None else "—")
m4.metric("Pipeline updated", ago(status["run_ts"]))

render_top_cards(trending)

sparks = {kind: load_sparks(kind, as_of) for kind in KINDS}

tab_day, tab_week, tab_month, tab_explore, tab_about = st.tabs(
    [WINDOWS["day"], WINDOWS["week"], WINDOWS["month"], "Explore", "About"]
)

for tab, window in zip([tab_day, tab_week, tab_month], WINDOWS):
    with tab:
        if window == "month":
            st.caption("**Most used** — ranked by unique authors over the last 31 days.")
        elif window == "week":
            st.caption("**Trending** — the last 7 days compared with the 7 days before.")
        else:
            st.caption("**Trending** — yesterday compared with each item's average over the previous 7 days.")
        for sub, kind in zip(st.tabs([v["tab"] for v in KINDS.values()]), KINDS):
            with sub:
                render_list(kind, window, trending, sparks[kind])

with tab_explore:
    render_spike_map(as_of)
    st.divider()
    render_weekday_heatmap(as_of)

with tab_about:
    render_about()