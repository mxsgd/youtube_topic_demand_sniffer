"""Label videos, comments or channels with a local Ollama model. Runs on your PC, not in Databricks.

    python label_local.py videos   to_label.jsonl          labels.jsonl
    python label_local.py comments comments_to_label.jsonl comment_labels.jsonl
    python label_local.py channels channels_to_label.jsonl channel_labels.jsonl

Resumable: items already in the output file are skipped, so stop (Ctrl+C) and rerun any time.
Stdlib only — no pip installs needed.
"""
import json
import sys
import urllib.request
from pathlib import Path

MODEL = "qwen3:8b"
OLLAMA = "http://localhost:11434/api/chat"

VIDEO_PROMPT = """You label YouTube videos. Answer about the video you are given:
- main_topic: the one specific thing the video is about, in English, 1-5 words. Prefer a name
  (place, person, group, event, creature, work); if there is none, the core concept ("dreams").
  Ignore format words (documentary, explained, full movie, iceberg, tier list, ranking, top 10,
  compilation), festivals, series names and channel branding. For an iceberg / list video, the topic
  is what the list is made of.
- topic_type: what kind of thing main_topic is.
- is_video_essay: true for a researched, narrated deep dive or documentary on one subject;
  false for vlogs, news clips, lectures, podcasts, compilations, music, gameplay, trailers.
Polish videos get English answers too.

Examples:
"America's Most Secretive Jewish Community: Hasidic Jews (48 Hours Inside)" -> Hasidic Jews, group
"Life in the Coldest Village on Earth (-71°C)" -> Oymyakon, place
"The Unsolved Internet Mysteries Iceberg Explained" -> Internet mysteries, phenomenon
"Przełęcz Diatłowa - co naprawdę się stało?" -> Dyatlov Pass incident, event"""

COMMENT_PROMPT = """You judge what a YouTube comment (English or Polish) says about the QUALITY of the video.
Only count what the comment explicitly says; a reaction to the subject is not a quality judgement
("this is terrifying" is about the story, not the video).
- praises_research: praises research, sources, accuracy or depth ("so well researched", "świetnie przygotowane").
- praises_storytelling: praises narration, writing, editing, pacing or atmosphere.
- wants_more: asks for a sequel, a part 2, or more videos like this.
- complaint: the main quality complaint, or "none".
  clickbait = title/thumbnail promised more; ai_voice = AI narration or AI-generated content;
  inaccurate = factual errors; low_effort = stolen, reuploaded, padded or lazy; other = any other complaint."""

# Your categories — edit freely. Fewer, clearly different ones label more consistently than many fuzzy ones.
CATEGORIES = [
    "internet mysteries & icebergs", "true crime", "paranormal, cryptids & conspiracies",
    "horror fiction & creepypasta lore", "history", "archaeology & ancient civilizations",
    "science & nature", "space", "technology & AI", "film & TV analysis", "anime & comics",
    "video game lore & analysis", "music analysis", "internet culture & creator drama",
    "sociology & subcultures", "politics & current affairs", "religion & mythology",
    "geography & places", "philosophy & psychology", "business & money",
    "other",
]

CHANNEL_PROMPT = """You sort YouTube channels (English or Polish) by what their videos are about.
You get the channel name and its most viewed video titles, each with its main topic in [brackets] when known.
- category: the category that fits most of the titles; if the channel mixes, the one of its top titles.
  "other" only when none fits (vlogs, gaming streams, kids, music videos, news clips, sports).
- niche: what the channel specifically covers, in English, 2-4 words, narrower than the category
  ("analog horror lore", "Polish crime cases", "Cold War history", "pop star downfalls")."""

TASKS = {  # task -> (id field, prompt, the predetermined questions, text sent to the model)
    "videos": ("video_id", VIDEO_PROMPT, {
        "main_topic": {"type": "string"},
        "topic_type": {"type": "string",
                       "enum": ["place", "person", "group", "creature", "event", "phenomenon", "work", "concept"]},
        "is_video_essay": {"type": "boolean"},
    }, lambda v: f"Title: {v['title']}\nDescription: {v.get('description') or ''}"),
    "comments": ("comment_id", COMMENT_PROMPT, {
        "praises_research": {"type": "boolean"},
        "praises_storytelling": {"type": "boolean"},
        "wants_more": {"type": "boolean"},
        "complaint": {"type": "string",
                      "enum": ["none", "clickbait", "ai_voice", "inaccurate", "low_effort", "other"]},
    }, lambda c: f"Comment: {c['text']}"),
    "channels": ("channel_id", CHANNEL_PROMPT, {
        "category": {"type": "string", "enum": CATEGORIES},
        "niche": {"type": "string"},
    }, lambda c: f"Channel: {c['channel']}\nTop videos:\n" + "\n".join(f"- {t}" for t in c["titles"])),
}


def ask(prompt, fields, text):
    body = {
        "model": MODEL,
        "messages": [{"role": "system", "content": prompt}, {"role": "user", "content": text}],
        # Ollama constrains generation to this schema -> always valid JSON with exactly these fields
        "format": {"type": "object", "properties": fields, "required": list(fields)},
        "think": False,  # qwen3 would otherwise "reason" first: slower, no better for this
        "stream": False,
        "options": {"temperature": 0},
    }
    req = urllib.request.Request(OLLAMA, json.dumps(body).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(json.loads(r.read())["message"]["content"])


def run(task, src, out, ask=ask):
    key, prompt, fields, to_text = TASKS[task]
    done = {json.loads(line)[key] for line in out.open(encoding="utf-8")} if out.exists() else set()
    todo = [item for item in map(json.loads, src.open(encoding="utf-8")) if item[key] not in done]
    print(f"{len(done)} already labelled, {len(todo)} to go")
    with out.open("a", encoding="utf-8") as f:
        for i, item in enumerate(todo, 1):
            try:
                answer = ask(prompt, fields, to_text(item))
            except Exception as e:  # skipped items are retried on the next run
                print("failed", item[key], e)
                continue
            f.write(json.dumps({key: item[key], **answer}, ensure_ascii=False) + "\n")
            f.flush()  # written per item, so Ctrl+C or a crash loses nothing
            if i % 50 == 0:
                print(f"{i}/{len(todo)}")


if __name__ == "__main__":
    run(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]))
