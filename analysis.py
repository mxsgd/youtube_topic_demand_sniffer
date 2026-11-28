# Databricks notebook source
# MAGIC %md
# MAGIC # Topic gaps in video essays: global demand vs Polish supply
# MAGIC Topics that pull big views in global video essays but barely show up among Polish ones.

# COMMAND ----------

import math

from pyspark.sql import functions as F

# side ("global"/"pl") is set at ingest; same video appears across days/queries -> keep max views once
videos = (spark.table("youtube.essays")
          .groupBy("side", "video_id").agg(F.max("views").alias("views"), F.first("topics").alias("topics"))
          .withColumn("topic", F.explode("topics")))

per_side = videos.groupBy("side", "topic").agg(F.count("*").alias("videos"), F.sum("views").alias("views"))

pdf = per_side.toPandas().pivot(index="topic", columns="side", values=["videos", "views"]).fillna(0)
pdf.columns = [f"{s}_{m}" for m, s in pdf.columns]
pdf["global_share"] = pdf.global_views / pdf.global_views.sum()
pdf["pl_share"] = pdf.pl_videos / pdf.pl_videos.sum()

# COMMAND ----------


def gap_score(global_share: float, pl_share: float, global_videos: int) -> float:
    eps = 0.005
    over = math.log((global_share + eps) / (pl_share + eps))
    confidence = min(1, global_videos / 5)
    return over * confidence


pdf["gap"] = [gap_score(g, p, n) for g, p, n in zip(pdf.global_share, pdf.pl_share, pdf.global_videos)]
display(pdf.sort_values("gap", ascending=False).reset_index().head(30))

# COMMAND ----------

# MAGIC %md Example videos for the top gaps — what the global winners actually look like.

# COMMAND ----------

top = pdf.sort_values("gap", ascending=False).head(10).index.tolist()
display(spark.table("youtube.essays").where("side = 'global'")
        .withColumn("topic", F.explode("topics")).where(F.col("topic").isin(top))
        .groupBy("topic", "title", "channel")
        .agg(F.max("views").alias("views"),
             F.first(F.substring("description", 1, 400), ignorenulls=True).alias("description"),
             F.first("tags", ignorenulls=True).alias("tags"))
        .orderBy("topic", F.desc("views")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Channel quality signals — both kinds, side by side
# MAGIC Algorithm signal: `views_per_sub` (how far YouTube pushed it past the fanbase).
# MAGIC Viewer signals: like/comment rates + what labelled comments say. Needs `comments.py` run at least once.
# MAGIC Medians per channel, so one viral video doesn't define a channel. Check `videos` and
# MAGIC `labelled_comments` before trusting a row.

# COMMAND ----------

channel_quality = spark.sql("""
  WITH v AS (
    SELECT side, video_id, first(channel) AS channel, max(views) AS views, max(likes) AS likes,
           max(comments) AS comments, max(channel_subs) AS subs
    FROM youtube.essays GROUP BY side, video_id),
  c AS (
    SELECT c.video_id, count(*) AS n,
           avg(cast(l.praises_research AS int)) AS praise_research,
           avg(cast(l.praises_storytelling AS int)) AS praise_story,
           avg(cast(l.wants_more AS int)) AS wants_more,
           avg(cast(l.complaint = 'ai_voice' AS int)) AS ai_voice,
           avg(cast(l.complaint != 'none' AS int)) AS any_complaint
    FROM youtube.comments c JOIN youtube.comment_labels l USING (comment_id)
    GROUP BY c.video_id)
  SELECT v.side, v.channel, count(*) AS videos, max(v.subs) AS subs,
         median(v.views / nullif(v.subs, 0)) AS views_per_sub,
         median(v.likes / nullif(v.views, 0)) AS like_rate,
         median(v.comments / nullif(v.views, 0)) AS comment_rate,
         coalesce(sum(c.n), 0) AS labelled_comments,
         avg(c.praise_research) AS praise_research, avg(c.praise_story) AS praise_story,
         avg(c.wants_more) AS wants_more, avg(c.ai_voice) AS ai_voice, avg(c.any_complaint) AS any_complaint
  FROM v
  LEFT JOIN youtube.video_labels l USING (video_id)
  LEFT JOIN c USING (video_id)
  WHERE coalesce(l.is_video_essay, true)
  GROUP BY v.side, v.channel
  ORDER BY v.side, videos DESC
""")
display(channel_quality)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Which signals agree with your own judgement?
# MAGIC Compares each signal to `handwrittenchannellabels.txt` (slop < ok < good < goat).
# MAGIC `spearman` = do higher tiers get higher values? +1 perfect, 0 unrelated, −1 reversed (good for complaints).
# MAGIC With ~20 channels, treat |spearman| < 0.45 as noise.

# COMMAND ----------

import pandas as pd

TIERS = {"slop": 0, "ok": 1, "good": 2, "goat": 3}
SIGNALS = ["views_per_sub", "like_rate", "comment_rate", "praise_research", "praise_story",
           "wants_more", "ai_voice", "any_complaint"]


def tier_check(quality, labels):
    """quality: one row per channel with SIGNALS; labels: channel_name;quality. Returns (per-tier medians, spearman, missing)."""
    labels = labels.assign(key=labels.channel_name.str.strip().str.lower(), quality=labels.quality.str.strip())
    labels = labels.assign(tier=labels.quality.map(TIERS))
    quality = quality.assign(key=quality.channel.str.strip().str.lower())
    joined = labels.merge(quality, on="key", how="left")
    missing = joined[joined.videos.isna()].channel_name.tolist()
    found = joined.dropna(subset=["videos"])
    medians = (found.groupby("quality")[SIGNALS + ["videos", "labelled_comments"]].agg(lambda s: s.astype(float).median())
               .reindex(list(TIERS)))
    # spearman = pearson on ranks (no scipy needed); ties get their average rank
    spearman = found[SIGNALS].astype(float).rank().corrwith(found.tier.astype(float).rank()).rename("spearman")
    return medians, spearman, missing


labels = pd.read_csv("handwrittenchannellabels.txt", sep=";")  # read straight from the Git folder
medians, spearman, missing = tier_check(channel_quality.toPandas(), labels)
print("not in the data (channel name must match YouTube's exactly):", missing or "none")
display(medians.reset_index())
display(spearman.reset_index().rename(columns={"index": "signal"}))
