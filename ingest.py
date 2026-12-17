# Databricks notebook source
# MAGIC %md
# MAGIC # Ingest: daily snapshot of long-form video essays (global vs Polish)
# MAGIC Searches YouTube for long (20+ min) essay/documentary-style videos from the last 2 years, most-viewed first.
# MAGIC Quota: every search page costs 100 of the 10,000 daily units -> queries x PAGES x 100 must stay well under that.

# COMMAND ----------

import datetime
import re

import requests
from pyspark.sql import functions as F

API_KEY = dbutils.secrets.get("youtube", "api_key")
TABLE = "youtube.essays"
PAGES = 2
SINCE = (datetime.datetime.utcnow() - datetime.timedelta(days=730)).strftime("%Y-%m-%dT%H:%M:%SZ")

#these queries ARE the definition of "video essay" here
QUERIES = {
    "global": ["video essay", "documentary", "deep dive", "iceberg", "the history of", "analysis", "iceberg", "full story", "explained","in history"],
    "pl": ["video esej", "dokument", "historia", "analiza", "wyjaśniam", "tajemnica", "iceberg"],
}


STOP_AT = 9000      # quota units this run may spend; leaves room for comments.py (10,000/day total)
REFRESH_DAYS = 7    # a snowballed channel is fetched again after this many days
units = 0


def get(endpoint, **params):
    global units
    units += 100 if endpoint == "search" else 1  # everything else we call costs 1
    r = requests.get("https://www.googleapis.com/youtube/v3/" + endpoint,
                    params={**params, "key": API_KEY}, timeout=30)
    r.raise_for_status()
    return r.json()


def search(query, side):
    lang = {"relevanceLanguage": "pl", "regionCode": "PL"} if side == "pl" else {"relevanceLanguage": "en"}
    ids, token = [], None
    for _ in range(PAGES):
        j = get("search", part="id", q=query, type="video", videoDuration="long", order="viewCount",
                publishedAfter=SINCE, maxResults=50, pageToken=token, **lang)
        ids += [i["id"]["videoId"] for i in j["items"]]
        token = j.get("nextPageToken")
        if not token:
            break
    return ids


def is_polish(s):
    lang = s.get("defaultAudioLanguage") or s.get("defaultLanguage")
    return lang.startswith("pl") if lang else bool(re.search("[ąćęłńóśźż]", s["title"].lower()))


def minutes(iso):  # YouTube duration "PT1H2M30S" -> 62.5
    d, h, m, s = (int(x or 0) for x in
                  re.fullmatch(r"P(?:(\d+)D)?T?(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", iso).groups())
    return d * 1440 + h * 60 + m + s / 60


assert minutes("PT1H2M30S") == 62.5 and minutes("PT20M") == 20 and minutes("P0D") == 0


def video_rows(ids, side=None):
    """side=None (channel uploads): decided per video by is_polish."""
    rows = []
    for i in range(0, len(ids), 50):
        for v in get("videos", part="snippet,statistics,topicDetails,contentDetails",
                     id=",".join(ids[i:i + 50]))["items"]:
            s, st = v["snippet"], v.get("statistics", {})
            if minutes(v["contentDetails"]["duration"]) < 20:  # search pre-filters this, uploads don't
                continue
            if side == "pl" and not is_polish(s):
                continue
            rows.append((
                side or ("pl" if is_polish(s) else "global"),
                v["id"], s["title"], s["channelTitle"], s.get("defaultAudioLanguage"),
                [u.rsplit("/", 1)[-1] for u in v.get("topicDetails", {}).get("topicCategories", [])],
                int(st.get("viewCount", 0)), int(st.get("likeCount", 0)),
                int(st.get("commentCount", 0)), s["publishedAt"],
                s.get("description", ""), s.get("tags", []), s["channelId"],
            ))
    return rows


def channel_info(channel_ids):
    info = {}
    for i in range(0, len(channel_ids), 50):  # 1 quota unit per 50 channels
        for c in get("channels", part="statistics,contentDetails", id=",".join(channel_ids[i:i + 50]))["items"]:
            st = c["statistics"]
            info[c["id"]] = {
                "subs": None if st.get("hiddenSubscriberCount") else int(st.get("subscriberCount", 0)),
                "uploads": c["contentDetails"]["relatedPlaylists"]["uploads"],
            }
    return info


def uploads(playlist_id):
    """Video ids uploaded since SINCE. 1 unit per 50 videos (search: 100)."""
    ids, token = [], None
    while True:
        try:
            j = get("playlistItems", part="contentDetails", playlistId=playlist_id, maxResults=50, pageToken=token)
        except requests.HTTPError as e:
            if e.response.status_code == 404:  # channel without public uploads
                return ids
            raise
        recent = [i["contentDetails"]["videoId"] for i in j["items"]
                  if i["contentDetails"].get("videoPublishedAt", "") >= SINCE]
        ids += recent
        token = j.get("nextPageToken")
        if not token or len(recent) < len(j["items"]):  # newest first: hit an old one -> done
            return ids

# COMMAND ----------

SCHEMA = """side string, video_id string, title string, channel string, lang string,
topics array<string>, views long, likes long, comments long, published_at string,
description string, tags array<string>, channel_id string, channel_subs long, source string"""
CHANNEL_ID = 12  # position of channel_id in a video_rows tuple

spark.sql("CREATE SCHEMA IF NOT EXISTS youtube")
rows = []
for side, queries in QUERIES.items():
    ids = list(dict.fromkeys(i for q in queries for i in search(q, side)))
    rows += [r + ("search",) for r in video_rows(ids, side)]
print(f"search: {len(rows)} videos, {units} units")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Benchmark channels (handwrittenchannellabels.txt) → channel ids
# MAGIC Each new name costs one channel search (100 units), once — results are cached in `youtube.benchmark_channels`.
# MAGIC Check `youtube_title`: a wrong match → `UPDATE youtube.benchmark_channels SET channel_id = 'UC…' WHERE channel_name = '…'`.

# COMMAND ----------

spark.sql("""CREATE TABLE IF NOT EXISTS youtube.benchmark_channels
  (channel_name string, channel_id string, youtube_title string)""")
spark.sql("CREATE TABLE IF NOT EXISTS youtube.snowballed (channel_id string, done_date date)")

with open("handwrittenchannellabels.txt", encoding="utf-8") as f:  # read straight from the Git folder
    names = [line.split(";")[0].strip() for line in f.read().splitlines()[1:] if line.strip()]
known = {r.channel_name for r in spark.table("youtube.benchmark_channels").collect()}
resolved = []
for name in names:
    if name not in known:
        hit = get("search", part="snippet", q=name, type="channel", maxResults=1)["items"]
        # no hit -> stored as NULL so it isn't searched again every day
        resolved.append((name, hit[0]["id"]["channelId"], hit[0]["snippet"]["channelTitle"]) if hit else (name, None, None))
if resolved:
    (spark.createDataFrame(resolved, "channel_name string, channel_id string, youtube_title string")
       .write.mode("append").saveAsTable("youtube.benchmark_channels"))
display(spark.table("youtube.benchmark_channels"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Snowball: every long video the known channels uploaded since `SINCE`
# MAGIC Search only *discovers* channels; their uploads playlist then gives all their videos ~50× cheaper.
# MAGIC Stops at `STOP_AT` units; channels not reached today come first tomorrow. Rows get `source = 'uploads'`.

# COMMAND ----------

# Order = who gets the quota first. Tweak to taste.
queue = [r.channel_id for r in spark.sql("""
  SELECT channel_id
  FROM (SELECT channel_id, max(side = 'pl') AS pl, max(views) AS top_views FROM youtube.essays GROUP BY channel_id) e
  FULL OUTER JOIN (SELECT channel_id, true AS benchmark FROM youtube.benchmark_channels) b USING (channel_id)
  -- not today: a same-day rerun overwrites today's snapshot, so today's channels must be fetched again
  LEFT ANTI JOIN (SELECT channel_id FROM youtube.snowballed
                  WHERE done_date > date_sub(current_date(), :days) AND done_date < current_date()) s
    USING (channel_id)
  WHERE channel_id IS NOT NULL
  ORDER BY coalesce(b.benchmark, false) DESC, coalesce(e.pl, false) DESC, e.top_views DESC NULLS LAST
""", args={"days": REFRESH_DAYS}).collect()]

info = channel_info(list({r[CHANNEL_ID] for r in rows} | set(queue)))
seen, done = {r[1] for r in rows}, []
for cid in queue:
    if units >= STOP_AT:
        break
    if cid in info:  # deleted channels drop out of channel_info
        new = [i for i in uploads(info[cid]["uploads"]) if i not in seen]
        rows += [r + ("uploads",) for r in video_rows(new)]
        seen.update(new)
    done.append(cid)
print(f"snowball: {len(done)}/{len(queue)} channels, {len(rows)} videos total, {units} units")

# COMMAND ----------

# subscriber count is rounded by YouTube (3 significant digits) — fine for views/subs ratios
rows = [r[:CHANNEL_ID + 1] + (info.get(r[CHANNEL_ID], {}).get("subs"), r[-1]) for r in rows]

df = spark.createDataFrame(rows, SCHEMA).withColumn("snapshot_date", F.current_date())
today = df.select("snapshot_date").first()[0]
(df.write.mode("overwrite").option("replaceWhere", f"snapshot_date = '{today}'")
.option("mergeSchema", "true").saveAsTable(TABLE))
# marked only after the write succeeded, so a failed run retries the same channels
if done:
    (spark.createDataFrame([(c,) for c in done], "channel_id string").withColumn("done_date", F.current_date())
       .write.mode("append").saveAsTable("youtube.snowballed"))
display(spark.table(TABLE).groupBy("snapshot_date", "side", "source").count().orderBy("snapshot_date", "side"))
