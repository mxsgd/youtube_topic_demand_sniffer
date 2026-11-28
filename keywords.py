# Databricks notebook source
# MAGIC %md
# MAGIC # Keywords: the few words that say what each video is about
# MAGIC Reads `youtube.essays`, writes `youtube.essay_keywords` (top words per video).
# MAGIC No API calls — rerun as often as you like while tuning `JUNK` and the knobs below.

# COMMAND ----------

import math
import re
from collections import Counter

import pandas as pd
from pyspark.sql import functions as F

TOP_K = 8          # keywords kept per video
MAX_DF = 0.2       # word in >20% of a side's videos = filler ("the", "się", "documentary")
MIN_DF = 2         # word in only 1 video can't ever form a category
DESC_CHARS = 500   # descriptions start with the summary; the rest is links, sponsors, credits
WEIGHTS = {"title": 3, "tags": 2, "description": 1}

# YouTube boilerplate that slips under MAX_DF — add whatever junk you see in the output
JUNK = set("""
subscribe subscribers channel video videos patreon merch instagram twitter tiktok discord facebook
twitch spotify podcast sponsor sponsored sponsoring link links description download free code use
check follow support credits thanks thank watch today episode part full new http https www com
subskrybuj kanał kanału kanale film filmu filmie odcinek odcinka dzięki dziękuję zapraszam patronite
""".split())

URL = re.compile(r"https?://\S+|www\.\S+|\S+@\S+")
WORD = re.compile(r"[^\W\d_]{3,}")  # letters only (incl. ąćęłńóśźż), 3+ long


def words(text):
    return [w for w in WORD.findall(URL.sub(" ", text.lower())) if w not in JUNK]


def top_keywords(bags, top_k=TOP_K, min_df=MIN_DF, max_df=MAX_DF):
    """bags: one Counter(word -> weighted count) per video. Returns top_k words per video by TF-IDF."""
    n = len(bags)
    doc_freq = Counter(w for b in bags for w in b)
    idf = {w: math.log(n / d) for w, d in doc_freq.items() if min_df <= d <= max_df * n}
    out = []
    for b in bags:
        scored = {w: tf * idf[w] for w, tf in b.items() if w in idf}
        out.append(sorted(scored, key=scored.get, reverse=True)[:top_k])
    return out


# check: "the" is everywhere -> dropped; "bigfoot" is in 1 video -> dropped; shared rare words win
_b = [Counter(the=5, cryptid=3), Counter(the=1, cryptid=1, bigfoot=2), Counter(the=1, egypt=3),
      Counter(the=1, egypt=1, pyramid=1), Counter(the=2)]
assert top_keywords(_b, max_df=0.5) == [["cryptid"], ["cryptid"], ["egypt"], ["egypt"], []]

# COMMAND ----------

df = (spark.table("youtube.essays").groupBy("side", "video_id")
      .agg(F.first("title").alias("title"), F.max("views").alias("views"),
           F.first("description", ignorenulls=True).alias("description"),
           F.first("tags", ignorenulls=True).alias("tags"))
      .toPandas())
df["tags"] = df.tags.map(lambda t: " ".join(t) if t is not None else "")
df["description"] = df.description.fillna("").str[:DESC_CHARS]
df["bag"] = [Counter() for _ in range(len(df))]
for field, weight in WEIGHTS.items():
    for bag, text in zip(df.bag, df[field]):
        for w in words(text):
            bag[w] += weight

# separate per side: Polish filler ("się", "jak") is only common among Polish videos
keywords = {}
for _, g in df.groupby("side"):
    keywords.update(zip(g.index, top_keywords(list(g.bag))))
df["keywords"] = pd.Series(keywords)

spark.sql("CREATE SCHEMA IF NOT EXISTS youtube")
(spark.createDataFrame(df[["side", "video_id", "title", "views", "keywords"]],
                       "side string, video_id string, title string, views long, keywords array<string>")
   .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("youtube.essay_keywords"))

# COMMAND ----------

# MAGIC %md Spot-check: does each title's keyword list actually say what the video is about?

# COMMAND ----------

display(spark.table("youtube.essay_keywords").orderBy(F.desc("views")))

# COMMAND ----------

# MAGIC %md Vocabulary: most common keywords per side — raw material for your own categories.

# COMMAND ----------

display(spark.table("youtube.essay_keywords").withColumn("keyword", F.explode("keywords"))
        .groupBy("side", "keyword").agg(F.count("*").alias("videos"), F.sum("views").alias("views"))
        .orderBy("side", F.desc("videos")))
