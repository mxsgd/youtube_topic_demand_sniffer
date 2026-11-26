# youtube_demand_sniffer

Finds YouTube topics with big global demand that Polish YouTube under-serves.

- `ingest.py` — daily snapshot of trending videos (10 global regions + PL) → Delta table `youtube.trending`
- `analysis.py` — per-topic global view share vs. Polish video share → ranked gap list

## Setup

1. Get a YouTube Data API v3 key (Google Cloud Console → enable "YouTube Data API v3" → Credentials).
2. Store it as a Databricks secret:
   ```
   databricks secrets create-scope youtube
   databricks secrets put-secret youtube api_key
   ```
3. In Databricks: Workspace → Create → Git folder → this repo. Both `.py` files open as notebooks.
4. Run `ingest.py` once, then schedule it as a daily Job. Quota use is ~44 units/day (of 10,000).
5. After a week or two of snapshots, run `analysis.py`.

## Caveats

- Trending ≠ all uploads: "supply" here is what *made it* to trending in PL, not everything published.
- Topics come from YouTube's `topicCategories` (Wikipedia-based, ~60 values) — coarse but language-neutral.
