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
PAGES = 2  # 50 results per page
SINCE = (datetime.datetime.utcnow() - datetime.timedelta(days=730)).strftime("%Y-%m-%dT%H:%M:%SZ")

# ponytail: these queries ARE the definition of "video essay" here — the knob worth tuning most
QUERIES = {
    "global": ["video essay", "documentary", "deep dive", "iceberg explained", "the history of", "analysis"],
    "pl": ["video esej", "dokument", "historia", "analiza", "wyjaśniam", "tajemnica"],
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
    # no language set -> fall back to Polish letters in the title
    return lang.startswith("pl") if lang else bool(re.search("[ąćęłńóśźż]", s["title"].lower()))


def video_rows(ids, side):
    rows = []
    for i in range(0, len(ids), 50):  # videos.list takes max 50 ids per call
        for v in get("videos", part="snippet,statistics,topicDetails", id=",".join(ids[i:i + 50]))["items"]:
            s, st = v["snippet"], v.get("statistics", {})
            if side == "pl" and not is_polish(s):
                continue  # relevanceLanguage only biases search; English videos still slip in
            rows.append((
                side, v["id"], s["title"], s["channelTitle"], s.get("defaultAudioLanguage"),
                # Wikipedia URLs -> "Video_game_culture": language-neutral topic keys
                [u.rsplit("/", 1)[-1] for u in v.get("topicDetails", {}).get("topicCategories", [])],
                int(st.get("viewCount", 0)), int(st.get("likeCount", 0)),
                int(st.get("commentCount", 0)), s["publishedAt"],
            ))
    return rows

# COMMAND ----------

SCHEMA = """side string, video_id string, title string, channel string, lang string,
topics array<string>, views long, likes long, comments long, published_at string"""

spark.sql("CREATE SCHEMA IF NOT EXISTS youtube")
rows = []
for side, queries in QUERIES.items():
    ids = list(dict.fromkeys(i for q in queries for i in search(q, side)))  # dedupe across queries
    rows += video_rows(ids, side)

df = spark.createDataFrame(rows, SCHEMA).withColumn("snapshot_date", F.current_date())
today = df.select("snapshot_date").first()[0]
# replaceWhere makes same-day reruns idempotent instead of duplicating
(df.write.mode("overwrite").option("replaceWhere", f"snapshot_date = '{today}'")
   .saveAsTable(TABLE))
display(spark.table(TABLE).groupBy("snapshot_date", "side").count().orderBy("snapshot_date", "side"))
