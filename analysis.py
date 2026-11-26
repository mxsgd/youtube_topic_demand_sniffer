# Databricks notebook source
# MAGIC %md
# MAGIC # Topic gaps in video essays: global demand vs Polish supply
# MAGIC Topics that pull big views in global video essays but barely show up among Polish ones.

# COMMAND ----------

from pyspark.sql import functions as F

# side ("global"/"pl") is set at ingest; the pl side is already filtered to Polish-language videos
videos = (spark.table("youtube.essays")
          # same video shows up across days/queries; views are cumulative -> keep the max once
          .groupBy("side", "video_id").agg(F.max("views").alias("views"), F.first("topics").alias("topics"))
          .withColumn("topic", F.explode("topics")))

per_side = videos.groupBy("side", "topic").agg(F.count("*").alias("videos"), F.sum("views").alias("views"))

# a few hundred topics at most -> pandas is fine from here
pdf = per_side.toPandas().pivot(index="topic", columns="side", values=["videos", "views"]).fillna(0)
pdf.columns = [f"{s}_{m}" for m, s in pdf.columns]
pdf["global_share"] = pdf.global_views / pdf.global_views.sum()  # demand: share of global views
pdf["pl_share"] = pdf.pl_videos / pdf.pl_videos.sum()            # supply: share of Polish videos

# COMMAND ----------


def gap_score(global_share: float, pl_share: float, global_videos: int) -> float:
    """How under-served is this topic in Polish YouTube? Higher = bigger opportunity.

    global_share  – fraction of all global trending views this topic got (0..1)
    pl_share      – fraction of Polish-language trending videos in this topic (0..1, often 0)
    global_videos – how many distinct global videos back the global_share (noise guard)
    """
    # TODO: your call — see the notes in the chat
    raise NotImplementedError


pdf["gap"] = [gap_score(g, p, n) for g, p, n in zip(pdf.global_share, pdf.pl_share, pdf.global_videos)]
display(pdf.sort_values("gap", ascending=False).reset_index().head(30))

# COMMAND ----------

# MAGIC %md Example videos for the top gaps — what the global winners actually look like.

# COMMAND ----------

top = pdf.sort_values("gap", ascending=False).head(10).index.tolist()
display(spark.table("youtube.essays").where("side = 'global'")
        .withColumn("topic", F.explode("topics")).where(F.col("topic").isin(top))
        .groupBy("topic", "title", "channel").agg(F.max("views").alias("views"))
        .orderBy("topic", F.desc("views")))
