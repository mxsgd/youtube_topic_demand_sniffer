# youtube_demand_sniffer

Finds video-essay topics with big global demand that Polish YouTube under-serves.

- `ingest.py` — daily snapshot of long-form (20+ min) video essays from the last 2 years, found via YouTube search: English queries = global side, Polish queries = Polish side → Delta table `youtube.essays`
- `keywords.py` — top 8 TF-IDF keywords per video from title, tags and description start → `youtube.essay_keywords` (no API calls)
- `topics.py` + `label_local.py` — main topic, topic type and "is it really an essay?" per video, answered by a local Ollama model on your PC → `youtube.video_labels`
- `comments.py` + `label_local.py comments` — top 20 comments per video, judged locally (praises research / storytelling, wants more, complaint type) → `youtube.comment_labels`
- `analysis.py` — per-topic share of global essay views vs. share of Polish essays → ranked gap list

## Setup

1. Get a YouTube Data API v3 key (Google Cloud Console → enable "YouTube Data API v3" → Credentials).
2. Store it as a Databricks secret:
   ```
   databricks secrets create-scope youtube
   databricks secrets put-secret youtube api_key
   ```
3. In Databricks: Workspace → Create → Git folder → this repo. Both `.py` files open as notebooks.
4. Run `ingest.py` once, then schedule it as a daily Job. Quota use is ~2,500 units/day (of 10,000).
5. After a week or two of snapshots, run `analysis.py`.

## Labelling videos locally (Ollama)

One-time: install Ollama (`winget install Ollama.Ollama`, non-admin shell), then `ollama pull qwen3:8b`.

1. Databricks: run the **Export** cell of `topics.py`.
2. On your PC, in this folder:
   ```
   databricks fs cp dbfs:/Volumes/workspace/youtube/files/to_label.jsonl . --overwrite
   python label_local.py videos to_label.jsonl labels.jsonl
   databricks fs cp labels.jsonl dbfs:/Volumes/workspace/youtube/files/labels.jsonl --overwrite
   ```
   Stop with Ctrl+C any time; rerunning continues where it left off.
3. Databricks: run the **Merge** cell of `topics.py`.

Comments work the same way: **Fetch + Export** in `comments.py`, then
```
databricks fs cp dbfs:/Volumes/workspace/youtube/files/comments_to_label.jsonl . --overwrite
python label_local.py comments comments_to_label.jsonl comment_labels.jsonl
databricks fs cp comment_labels.jsonl dbfs:/Volumes/workspace/youtube/files/comment_labels.jsonl --overwrite
```
and **Merge** in `comments.py`.

## Caveats

- "Video essay" = whatever the `QUERIES` in `ingest.py` find, filtered to 20+ minutes. Tune the queries.
- Search returns at most ~100 videos per query per day, most-viewed first — a sample, not all uploads.
- Topics come from YouTube's `topicCategories` (Wikipedia-based, ~60 values) — coarse but language-neutral.
