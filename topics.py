# Databricks notebook source
# MAGIC %md
# MAGIC # Video labels from a local LLM (Ollama on your PC)
# MAGIC 1. Run **Export** → downloads list of not-yet-labelled videos to a Volume
# MAGIC 2. On your PC: download it, run `label_local.py`, upload `labels.jsonl` (commands in README)
# MAGIC 3. Run **Merge** → labels land in `youtube.video_labels`

# COMMAND ----------

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
VOLUME = f"/Volumes/{CATALOG}/youtube/files"
TABLE = "youtube.video_labels"

spark.sql("CREATE VOLUME IF NOT EXISTS youtube.files")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {TABLE}
  (video_id string, main_topic string, topic_type string, is_video_essay boolean)""")

# COMMAND ----------

# MAGIC %md ## Export

# COMMAND ----------

todo = spark.sql(f"""
  SELECT e.video_id, first(e.title) AS title, first(substr(e.description, 1, 500), true) AS description
  FROM youtube.essays e LEFT ANTI JOIN {TABLE} t ON e.video_id = t.video_id
  GROUP BY e.video_id
""").toPandas()
# JSON lines, not CSV: descriptions are full of newlines and quotes
todo.to_json(f"{VOLUME}/to_label.jsonl", orient="records", lines=True, force_ascii=False)
print(len(todo), "videos to label ->", f"{VOLUME}/to_label.jsonl")

# COMMAND ----------

# MAGIC %md ## Merge (after uploading `labels.jsonl`)

# COMMAND ----------

import os

if not os.path.exists(f"{VOLUME}/labels.jsonl"):  # "Run all" right after Export lands here
    dbutils.notebook.exit("No labels.jsonl uploaded yet — label locally, upload, then run this cell.")

(spark.read.schema("video_id string, main_topic string, topic_type string, is_video_essay boolean")
   .json(f"{VOLUME}/labels.jsonl")
   .dropDuplicates(["video_id"])  # MERGE refuses two source rows for one target row
   .createOrReplaceTempView("new_labels"))

# MERGE = rerunning never duplicates; relabelled videos get updated
spark.sql(f"""
  MERGE INTO {TABLE} t USING new_labels s ON t.video_id = s.video_id
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")

display(spark.sql(f"""
  SELECT e.side, e.title, l.main_topic, l.topic_type, l.is_video_essay, max(e.views) AS views
  FROM youtube.essays e JOIN {TABLE} l USING (video_id)
  GROUP BY ALL ORDER BY views DESC
"""))
