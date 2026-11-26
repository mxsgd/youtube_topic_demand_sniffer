# Databricks notebook source
# MAGIC %md
# MAGIC # Ingest: daily YouTube trending snapshots
# MAGIC Pulls the top ~200 "mostPopular" videos per region and appends today's snapshot to a Delta table.
# MAGIC Schedule this as a daily Job — trending is a snapshot, the signal comes from accumulating days.

# COMMAND ----------

import requests
from pyspark.sql import functions as F

API_KEY = dbutils.secrets.get("youtube", "api_key")
GLOBAL_REGIONS = ["US", "GB", "IN", "BR", "DE", "FR", "JP", "KR", "MX", "ES"]
REGIONS = GLOBAL_REGIONS + ["PL"]
TABLE = "youtube.trending"

SCHEMA = """region string, video_id string, title string, channel string, category_id string,
lang string, topics array<string>, views long, likes long, comments long, published_at string"""


def fetch(region):
    rows, token = [], None
    while True:
        r = requests.get(
            "https://www.googleapis.com/youtube/v3/videos",
            params={"part": "snippet,statistics,topicDetails", "chart": "mostPopular",
                    "regionCode": region, "maxResults": 50, "pageToken": token, "key": API_KEY},
            timeout=30,
        )
        r.raise_for_status()
        j = r.json()
        for v in j["items"]:
            s, st = v["snippet"], v.get("statistics", {})
            rows.append((
                region, v["id"], s["title"], s["channelTitle"], s.get("categoryId"),
                s.get("defaultAudioLanguage") or s.get("defaultLanguage"),
                # Wikipedia URLs -> "Video_game_culture": language-neutral topic keys
                [u.rsplit("/", 1)[-1] for u in v.get("topicDetails", {}).get("topicCategories", [])],
                int(st.get("viewCount", 0)), int(st.get("likeCount", 0)),
                int(st.get("commentCount", 0)), s["publishedAt"],
            ))
        token = j.get("nextPageToken")
        if not token:
            return rows

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS youtube")
rows = [row for region in REGIONS for row in fetch(region)]
df = spark.createDataFrame(rows, SCHEMA).withColumn("snapshot_date", F.current_date())

# replaceWhere makes same-day reruns idempotent instead of duplicating
today = df.select("snapshot_date").first()[0]
(df.write.mode("overwrite").option("replaceWhere", f"snapshot_date = '{today}'")
   .saveAsTable(TABLE))
display(spark.table(TABLE).groupBy("snapshot_date", "region").count().orderBy("snapshot_date", "region"))
