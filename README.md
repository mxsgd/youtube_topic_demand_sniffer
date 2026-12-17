# youtube_demand_sniffer

Finds video-essay topics with big global demand that Polish YouTube under-serves.

- `ingest.py` — daily snapshot of long-form (20+ min) video essays from the last 2 years, found via YouTube search: English queries = global side, Polish queries = Polish side; then a "snowball" pulls every long upload of the channels search found plus the benchmark channels in `handwrittenchannellabels.txt` (`source` = `search` / `uploads`) → Delta table `youtube.essays`
- `keywords.py` — top 8 TF-IDF keywords per video from title, tags and description start → `youtube.essay_keywords` (no API calls)
- `topics.py` + `label_local.py` — main topic, topic type and "is it really an essay?" per video, answered by a local Ollama model on your PC → `youtube.video_labels`
- `comments.py` + `label_local.py comments` — top 20 comments per video, judged locally (praises research / storytelling, wants more, complaint type) → `youtube.comment_labels`
- `channels.py` + `label_local.py channels` — one row per channel (`youtube.channel_stats` view: side, subs, views, views/sub) and its category + niche from the local model → `youtube.channel_labels`
- `analysis.py` — per-topic and per-channel-category share of global views vs. share of Polish supply → ranked gap lists

## Setup

1. Get a YouTube Data API v3 key (Google Cloud Console → enable "YouTube Data API v3" → Credentials).
2. Store it as a Databricks secret:
   ```
   databricks secrets create-scope youtube
   databricks secrets put-secret youtube api_key
   ```
3. In Databricks: Workspace → Create → Git folder → this repo. Both `.py` files open as notebooks.
4. Run `ingest.py` once, then schedule it as a daily Job. Search uses ~3,400 units/day; the snowball spends the rest up to `STOP_AT` (9,000), refreshing each channel every `REFRESH_DAYS` (7). Don't rerun ingest more than once a day: every run spends the full budget again.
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

Channels too (after videos, so titles carry their `main_topic`): **Stats + Export** in `channels.py`, then
```
databricks fs cp dbfs:/Volumes/workspace/youtube/files/channels_to_label.jsonl . --overwrite
python label_local.py channels channels_to_label.jsonl channel_labels.jsonl
databricks fs cp channel_labels.jsonl dbfs:/Volumes/workspace/youtube/files/channel_labels.jsonl --overwrite
```
and **Merge** in `channels.py`. Edit `CATEGORIES` in `label_local.py` first; after changing them, delete
`channel_labels.jsonl` and relabel.

## Caveats

- "Video essay" = whatever the `QUERIES` in `ingest.py` find, filtered to 20+ minutes. Tune the queries.
- Search returns at most ~100 videos per query per day, most-viewed first — a sample, not all uploads.
  The snowball fills in whole channels, so prolific channels weigh more; filter `source = 'search'` to compare.
- Snowballed uploads aren't pre-filtered to essays (streams, podcasts) — rely on `is_video_essay` from the labels.
- Topics come from YouTube's `topicCategories` (Wikipedia-based, ~60 values) — coarse but language-neutral.
