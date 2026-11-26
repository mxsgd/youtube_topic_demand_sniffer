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
