# Databricks notebook source
# MAGIC %md
# MAGIC # Comments: quality signals from what viewers say
# MAGIC 1. **Fetch + Export** → top comments of up to `MAX_VIDEOS` new videos, exported for labelling
# MAGIC 2. On your PC: `python label_local.py comments comments_to_label.jsonl comment_labels.jsonl` (see README)
# MAGIC 3. **Merge** → answers land in `youtube.comment_labels`
# MAGIC Quota: 1 unit per video.

# COMMAND ----------

import os

import requests

API_KEY = dbutils.secrets.get("youtube", "api_key")
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
VOLUME = f"/Volumes/{CATALOG}/youtube/files"
PER_VIDEO = 20     # most relevant (≈ most liked) top-level comments
MAX_VIDEOS = 300   # per run; ~6,000 comments ≈ under an hour of local labelling

spark.sql("CREATE VOLUME IF NOT EXISTS youtube.files")
spark.sql("""CREATE TABLE IF NOT EXISTS youtube.comments
  (video_id string, comment_id string, text string, likes long)""")
spark.sql("""CREATE TABLE IF NOT EXISTS youtube.comment_labels
  (comment_id string, praises_research boolean, praises_storytelling boolean,
   wants_more boolean, complaint string)""")


def get(endpoint, **params):
    r = requests.get("https://www.googleapis.com/youtube/v3/" + endpoint,
                     params={**params, "key": API_KEY}, timeout=30)
    r.raise_for_status()
    return r.json()


def top_comments(video_id):
    try:
        j = get("commentThreads", part="snippet", videoId=video_id, maxResults=PER_VIDEO,
                order="relevance", textFormat="plainText")
    except requests.HTTPError as e:
        if e.response.status_code in (403, 404):  # comments disabled / video gone
            return [(video_id, None, None, 0)]
        raise
    rows = [(video_id, t["id"], c["textDisplay"][:1000], int(c.get("likeCount", 0)))
            for t in j["items"] for c in [t["snippet"]["topLevelComment"]["snippet"]]]
    # ponytail: a NULL row marks "fetched, nothing there" so the video isn't refetched every run
    return rows or [(video_id, None, None, 0)]

# COMMAND ----------

# MAGIC %md ## Fetch + Export

# COMMAND ----------

# Polish videos first (the quality question is about Polish supply), then the biggest videos;
# skip anything the video labels already say isn't an essay
todo = [r.video_id for r in spark.sql(f"""
  SELECT e.video_id
  FROM youtube.essays e
  LEFT JOIN youtube.video_labels l USING (video_id)
  LEFT ANTI JOIN youtube.comments c USING (video_id)
  WHERE coalesce(l.is_video_essay, true)
  GROUP BY e.video_id
  ORDER BY max(e.side = 'pl') DESC, max(e.views) DESC
  LIMIT {MAX_VIDEOS}
""").collect()]

rows = [row for v in todo for row in top_comments(v)]
if rows:
    (spark.createDataFrame(rows, "video_id string, comment_id string, text string, likes long")
       .write.mode("append").saveAsTable("youtube.comments"))

export = spark.sql("""
  SELECT c.comment_id, c.text FROM youtube.comments c
  LEFT ANTI JOIN youtube.comment_labels l USING (comment_id)
  WHERE c.comment_id IS NOT NULL
""").toPandas()
export.to_json(f"{VOLUME}/comments_to_label.jsonl", orient="records", lines=True, force_ascii=False)
print(f"fetched {len(todo)} videos; {len(export)} comments to label -> {VOLUME}/comments_to_label.jsonl")

# COMMAND ----------

# MAGIC %md ## Merge (after uploading `comment_labels.jsonl`)

# COMMAND ----------

path = f"{VOLUME}/comment_labels.jsonl"
if not os.path.exists(path):
    dbutils.notebook.exit("No comment_labels.jsonl uploaded yet — label locally, upload, then run this cell.")

(spark.read.schema("""comment_id string, praises_research boolean, praises_storytelling boolean,
                      wants_more boolean, complaint string""")
   .json(path).dropDuplicates(["comment_id"]).createOrReplaceTempView("new_comment_labels"))

spark.sql("""
  MERGE INTO youtube.comment_labels t USING new_comment_labels s ON t.comment_id = s.comment_id
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")
display(spark.sql("""
  SELECT c.text, l.* EXCEPT (comment_id) FROM youtube.comments c JOIN youtube.comment_labels l USING (comment_id)
  ORDER BY c.likes DESC LIMIT 100
"""))
