"""Label videos with a local Ollama model. Runs on your PC, not in Databricks.

    python label_local.py to_label.jsonl labels.jsonl

Resumable: videos already in labels.jsonl are skipped, so stop (Ctrl+C) and rerun any time.
Stdlib only — no pip installs needed.
"""
import json
import sys
import urllib.request
from pathlib import Path

MODEL = "qwen3:8b"
OLLAMA = "http://localhost:11434/api/chat"

# the predetermined questions: every video gets exactly these fields, nothing else
SCHEMA = {
    "type": "object",
    "properties": {
        "main_topic": {"type": "string"},
        "topic_type": {"type": "string",
                       "enum": ["place", "person", "group", "creature", "event", "phenomenon", "work", "concept"]},
        "is_video_essay": {"type": "boolean"},
    },
    "required": ["main_topic", "topic_type", "is_video_essay"],
}

PROMPT = """You label YouTube videos. Answer about the video you are given:
- main_topic: the one specific thing the video is about, in English, 1-5 words. Prefer a name
  (place, person, group, event, creature, work); if there is none, the core concept ("dreams").
  Ignore format words (documentary, explained, full movie), festivals, series names and channel branding.
- topic_type: what kind of thing main_topic is.
- is_video_essay: true for a researched, narrated deep dive or documentary on one subject;
  false for vlogs, news clips, lectures, podcasts, compilations, music, gameplay, trailers.
Polish videos get English answers too.

Examples:
"America's Most Secretive Jewish Community: Hasidic Jews (48 Hours Inside)" -> Hasidic Jews, group
"Life in the Coldest Village on Earth (-71°C)" -> Oymyakon, place
"Przełęcz Diatłowa - co naprawdę się stało?" -> Dyatlov Pass incident, event"""


def label(video):
    body = {
        "model": MODEL,
        "messages": [
            {"role": "system", "content": PROMPT},
            {"role": "user", "content": f"Title: {video['title']}\nDescription: {video.get('description') or ''}"},
        ],
        "format": SCHEMA,  # Ollama constrains generation to this schema -> always valid JSON
        "think": False,    # qwen3 would otherwise "reason" first: slower, no better for this
        "stream": False,
        "options": {"temperature": 0},
    }
    req = urllib.request.Request(OLLAMA, json.dumps(body).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(json.loads(r.read())["message"]["content"])


def run(src, out, label=label):
    done = {json.loads(line)["video_id"] for line in out.open(encoding="utf-8")} if out.exists() else set()
    todo = [v for v in map(json.loads, src.open(encoding="utf-8")) if v["video_id"] not in done]
    print(f"{len(done)} already labelled, {len(todo)} to go")
    with out.open("a", encoding="utf-8") as f:
        for i, v in enumerate(todo, 1):
            try:
                answer = label(v)
            except Exception as e:  # skipped videos are retried on the next run
                print("failed", v["video_id"], e)
                continue
            f.write(json.dumps({"video_id": v["video_id"], **answer}, ensure_ascii=False) + "\n")
            f.flush()  # written per video, so Ctrl+C or a crash loses nothing
            if i % 50 == 0:
                print(f"{i}/{len(todo)}")


if __name__ == "__main__":
    run(Path(sys.argv[1]), Path(sys.argv[2]))
