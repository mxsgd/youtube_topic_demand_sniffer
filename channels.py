# Databricks notebook source
# MAGIC %md
# MAGIC # Channel categories from a local LLM (Ollama on your PC)
# MAGIC 1. Run **Stats + Export** → `youtube.channel_stats` view + list of unlabelled channels on the Volume
# MAGIC 2. On your PC: download it, run `label_local.py channels`, upload `channel_labels.jsonl` (commands in README)
# MAGIC 3. Run **Merge** → categories land in `youtube.channel_labels`
# MAGIC
# MAGIC Run `topics.py` first if you can: each channel's titles go to the model with their `main_topic`.

# COMMAND ----------

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
VOLUME = f"/Volumes/{CATALOG}/youtube/files"
TABLE = "youtube.channel_labels"

spark.sql("CREATE VOLUME IF NOT EXISTS youtube.files")
spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} (channel_id string, category string, niche string)")

# COMMAND ----------

# MAGIC %md ## Stats: one row per channel
# MAGIC A view, not a table: it always reflects the latest `essays` + `video_labels`, nothing to refresh.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE VIEW youtube.channel_stats AS
WITH v AS (  -- one row per video; it repeats across daily snapshots and queries
  SELECT video_id, first(channel_id, true) AS channel_id, first(channel, true) AS channel,
         max(side = 'pl') AS pl, first(title) AS title, max(views) AS views, max(channel_subs) AS subs
  FROM youtube.essays GROUP BY video_id)
SELECT v.channel_id, first(v.channel) AS channel,
       -- uploads are sided per video (is_polish), so a channel is Polish if most of its videos are
       CASE WHEN avg(cast(v.pl AS int)) > 0.5 THEN 'pl' ELSE 'global' END AS side,
       max(v.subs) AS subs, count(*) AS videos,
       avg(cast(coalesce(l.is_video_essay, true) AS int)) AS essay_share,
       sum(v.views) AS total_views, median(v.views) AS median_views,
       median(v.views / nullif(v.subs, 0)) AS views_per_sub,
       -- what the model sees: 15 most viewed titles, each with its main_topic if labelled
       slice(transform(sort_array(collect_list(struct(v.views, v.title, l.main_topic)), false),
                       x -> concat(x.title, coalesce(concat(' [', x.main_topic, ']'), ''))), 1, 15) AS titles
FROM v LEFT JOIN youtube.video_labels l USING (video_id)
WHERE v.channel_id IS NOT NULL
GROUP BY v.channel_id
""")
display(spark.sql("SELECT side, count(*) AS channels, sum(videos) AS videos FROM youtube.channel_stats GROUP BY side"))

# COMMAND ----------

# MAGIC %md ## Export

# COMMAND ----------

todo = spark.sql(f"""
  SELECT s.channel_id, s.channel, s.titles
  FROM youtube.channel_stats s LEFT ANTI JOIN {TABLE} t ON s.channel_id = t.channel_id
""").toPandas()
todo.to_json(f"{VOLUME}/channels_to_label.jsonl", orient="records", lines=True, force_ascii=False)
print(len(todo), "channels to label ->", f"{VOLUME}/channels_to_label.jsonl")

# COMMAND ----------

# MAGIC %md ## Merge (after uploading `channel_labels.jsonl`)

# COMMAND ----------

import os

if not os.path.exists(f"{VOLUME}/channel_labels.jsonl"):  # "Run all" right after Export lands here
    dbutils.notebook.exit("No channel_labels.jsonl uploaded yet — label locally, upload, then run this cell.")

(spark.read.schema("channel_id string, category string, niche string")
   .json(f"{VOLUME}/channel_labels.jsonl")
   .dropDuplicates(["channel_id"])
   .createOrReplaceTempView("new_labels"))

spark.sql(f"""
  MERGE INTO {TABLE} t USING new_labels s ON t.channel_id = s.channel_id
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")

display(spark.sql(f"""
  SELECT s.side, l.category, l.niche, s.channel, s.subs, s.videos, s.views_per_sub
  FROM youtube.channel_stats s JOIN {TABLE} l USING (channel_id)
  ORDER BY s.side, l.category, s.subs DESC
"""))
