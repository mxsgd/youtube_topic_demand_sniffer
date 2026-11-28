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


def get(endpoint, **params):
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


def video_rows(ids, side):
    rows = []
    for i in range(0, len(ids), 50):
        for v in get("videos", part="snippet,statistics,topicDetails", id=",".join(ids[i:i + 50]))["items"]:
            s, st = v["snippet"], v.get("statistics", {})
            if side == "pl" and not is_polish(s):
                continue
            rows.append((
                side, v["id"], s["title"], s["channelTitle"], s.get("defaultAudioLanguage"),
                [u.rsplit("/", 1)[-1] for u in v.get("topicDetails", {}).get("topicCategories", [])],
                int(st.get("viewCount", 0)), int(st.get("likeCount", 0)),
                int(st.get("commentCount", 0)), s["publishedAt"],
                s.get("description", ""), s.get("tags", []), s["channelId"],
            ))
    return rows


def subscribers(channel_ids):
    subs = {}
    for i in range(0, len(channel_ids), 50):  # 1 quota unit per 50 channels
        for c in get("channels", part="statistics", id=",".join(channel_ids[i:i + 50]))["items"]:
            st = c["statistics"]
            subs[c["id"]] = None if st.get("hiddenSubscriberCount") else int(st.get("subscriberCount", 0))
    return subs

# COMMAND ----------

SCHEMA = """side string, video_id string, title string, channel string, lang string,
topics array<string>, views long, likes long, comments long, published_at string,
description string, tags array<string>, channel_id string, channel_subs long"""

spark.sql("CREATE SCHEMA IF NOT EXISTS youtube")
rows = []
for side, queries in QUERIES.items():
    ids = list(dict.fromkeys(i for q in queries for i in search(q, side)))
    rows += video_rows(ids, side)

# subscriber count is rounded by YouTube (3 significant digits) — fine for views/subs ratios
subs = subscribers(list({r[-1] for r in rows}))
rows = [r + (subs.get(r[-1]),) for r in rows]

df = spark.createDataFrame(rows, SCHEMA).withColumn("snapshot_date", F.current_date())
today = df.select("snapshot_date").first()[0]
(df.write.mode("overwrite").option("replaceWhere", f"snapshot_date = '{today}'")
.option("mergeSchema", "true").saveAsTable(TABLE))
display(spark.table(TABLE).groupBy("snapshot_date", "side").count().orderBy("snapshot_date", "side"))
