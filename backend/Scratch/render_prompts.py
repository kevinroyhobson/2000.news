"""Render every prompt the backend sends, filled in with prod data.

Each pipeline step gets a markdown file in prompts/ at the repo root, holding
the exact requests that step sends: settings, system prompt, tools and
messages. The data comes from prompts/snapshot.json, so a change to a prompt
shows up as a diff in the rendered files. --refresh retakes the snapshot from
prod first (read-only, about 2 MB).

The prompt builders run for real. Their AWS, Anthropic and Langfuse imports
are stubbed: DynamoDB reads are answered from the snapshot, and each model
call is recorded instead of sent.
"""

import argparse
import contextlib
import datetime
import importlib
import io
import json
import math
import os
import pathlib
import random
import sys
import types
from dataclasses import dataclass
from unittest import mock

BACKEND = pathlib.Path(__file__).resolve().parents[1]
PROMPTS_DIR = BACKEND.parent / "prompts"
SNAPSHOT_PATH = PROMPTS_DIR / "snapshot.json"

MODULES = {
    "fetch": "Fetch.fetch",
    "fetch_editor": "Fetch.editor",
    "subvert": "Subvert.subvert",
    "pipeline": "Subvert.pipeline",
    "tournament": "Tournament.pipeline",
    "shadow": "ShadowRank.pipeline",
    "scoop": "TelegramScoop.scoop",
    "scoop_editor": "TelegramScoop.editor",
    "article": "TelegramScoop.article",
    "curation": "lib.curation",
}
EXEMPLAR_CACHE_KEY = {"YearMonthDay": "META", "HeadlineId": "outstanding_exemplars"}
FINAL_SIZE = 20
GROUP_SIZE = 15
CROSS_DAY_TOP_N = 16


@dataclass(frozen=True)
class Call:
    title: str
    params: dict
    note: str = ""


@dataclass(frozen=True)
class Page:
    filename: str
    title: str
    intro: str
    calls: list


def main():
    parser = argparse.ArgumentParser(description="Render every prompt the backend sends into prompts/.")
    parser.add_argument("--refresh", action="store_true",
                        help="retake prompts/snapshot.json from prod first (read-only, about 2 MB)")
    args = parser.parse_args()
    if args.refresh:
        sys.path.insert(0, str(BACKEND))
        from Scratch.prompt_snapshot import take_snapshot
        previous = read_snapshot() if SNAPSHOT_PATH.exists() else {}
        SNAPSHOT_PATH.write_text(json.dumps(take_snapshot(previous), indent=1, ensure_ascii=False) + "\n")
        print(f"Snapshot written to {SNAPSHOT_PATH}")
    write_pages(render_all(read_snapshot()))


def read_snapshot() -> dict:
    return json.loads(SNAPSHOT_PATH.read_text())


def write_pages(rendered: dict):
    for stale in set(PROMPTS_DIR.glob("*.md")) - {PROMPTS_DIR / name for name in rendered}:
        stale.unlink()
    for name, text in rendered.items():
        (PROMPTS_DIR / name).write_text(text)
    print(f"Rendered {len(rendered)} files into {PROMPTS_DIR}")


def render_all(snapshot: dict) -> dict:
    """Every prompt page, as {filename: markdown}."""
    with _stubbed_backend(snapshot) as m:
        pages = [
            _fetch_editor_page(m, snapshot),
            *_subvert_pages(m, snapshot),
            _tournament_page(m, snapshot),
            _shadow_page(m, snapshot),
            _curation_page(m, snapshot),
            _scoop_editor_page(m, snapshot),
            _article_page(m, snapshot),
        ]
    return {page.filename: render_page(page) for page in pages}


# ---------------------------------------------------------------------------
# Pages
# ---------------------------------------------------------------------------

def _fetch_editor_page(m, snapshot: dict) -> Page:
    pinned_labels = {plan["label"] for plan in m.fetch.PINNED_PLAN}
    offered_labels = {plan["label"] for plan in m.fetch.EDITOR_PLAN}
    pool_size = sum(plan["pool"] for plan in m.fetch.EDITOR_PLAN)
    pinned = [_candidate(m, story, pinned=True)
              for story in snapshot["stories"] if story.get("FetchCategory") in pinned_labels]
    offered = [_candidate(m, story, pinned=False)
               for story in snapshot["stories"] if story.get("FetchCategory") in offered_labels][:pool_size]
    candidates = pinned + offered

    client = RecordingClient()
    m.fetch_editor._client = client
    m.fetch_editor.random = random.Random(0)
    m.fetch_editor.pick_stories(candidates, m.fetch.EDITOR_PICK_COUNT, m.fetch.MAX_MASHUPS)
    return Page(
        "01-fetch-editor.md", "Fetch: the assignment editor",
        "`Fetch/editor.py` · `pick_stories`. One call per Fetch run, four runs a day: the "
        "editor reads the candidate pool and picks the stories the writers get, each with a "
        "note that rides along to the brainstorm.\n\n"
        f"The candidates are the {len(candidates)} stories Fetch filed on {snapshot['day']}, "
        "standing in for one run's pool. A real pool holds stories nobody has filed yet.",
        [Call("Pick the stories", client.requests[0])],
    )


def _subvert_pages(m, snapshot: dict) -> list:
    words = snapshot["random_words"]
    per_story = len(words) // len(snapshot["featured"])
    stories = [
        {**m.subvert.pipeline_story(featured["story"]), "random_words": words[i * per_story:(i + 1) * per_story]}
        for i, featured in enumerate(snapshot["featured"])
    ]
    brainstorms = [m.pipeline.build_brainstorm_request(story, i) for i, story in enumerate(stories)]

    m.pipeline.random = random.Random(0)
    angles_per_story = [
        m.pipeline.angles_from_brainstorm(story, request, _brainstorm_result(featured["angles"]))
        for story, request, featured in zip(stories, brainstorms, snapshot["featured"])
    ]
    generates = {r["custom_id"]: r for r in m.pipeline.build_generate_requests(stories, angles_per_story)}

    titles = ["A single story", "A mashup"]
    brainstorm_page = Page(
        "02-subvert-brainstorm.md", "Subvert: brainstorm",
        "`Subvert/pipeline.py` · `build_brainstorm_request`. One call per story, in an "
        "Anthropic batch (`Subvert/on_demand.py` sends the same request synchronously for "
        f"Telegram). It returns {m.pipeline.ANGLES_PER_STORY} comedic angles.\n\n"
        f"Stories are from {snapshot['day']}. The few-shot examples at the end come from the "
        "exemplar cache and the judge's recent #1s, as of the snapshot.",
        [Call(title, request["params"]) for title, request in zip(titles, brainstorms)],
    )
    generate_page = Page(
        "03-subvert-generate.md", "Subvert: generate",
        "`Subvert/pipeline.py` · `build_generate_requests`. One call per angle, batched like "
        f"the brainstorm, each returning {m.pipeline.HEADLINES_PER_ANGLE} headlines. Shown here: the "
        "first angle of each story above.\n\n"
        "Angles are the real ones the writers worked from, minus their keywords: headlines "
        "don't keep them, so the keywords line is empty here and carries two to four words in prod.",
        [Call(title, generates[f"gen-{i}-0"]["params"]) for i, title in enumerate(titles)],
    )
    return [brainstorm_page, generate_page]


def _tournament_page(m, snapshot: dict) -> Page:
    t = m.tournament
    day = snapshot["day"]
    top_today = snapshot["top_ranked"][day]
    mass_cut_groups = math.ceil(t.SURVIVOR_COUNT / 3)

    # Whether a round is a mass cut depends only on how many groups it has,
    # so the groups past the first are empty stand-ins.
    mass_cut = t._build_round_requests({
        "mode": "same_day", "round_num": 1, "remaining": snapshot["day_headline_count"],
        "groups": [_refs(snapshot["random_group"])] + [[] for _ in range(mass_cut_groups - 1)],
    })[0]
    full_rank_group = _refs(top_today[FINAL_SIZE - GROUP_SIZE:FINAL_SIZE])
    full_rank = t._build_round_requests({
        "mode": "same_day", "round_num": 2, "remaining": len(full_rank_group),
        "groups": [full_rank_group],
    })[0]
    finals = t._build_final_requests({"mode": "same_day", "final_group": _refs(top_today[:FINAL_SIZE])})

    t.random = random.Random(0)
    cross_day = t._build_round_requests({**t.load_cross_day({"day": day}), "round_num": 1})[0]

    calls = [
        Call("Same-day mass cut", mass_cut["params"],
             f"Early rounds, while three winners from every group still leave more than "
             f"{t.SURVIVOR_COUNT} survivors. A random group of {day}'s headlines."),
        Call("Same-day ranking round", full_rank["params"],
             "Later elimination rounds, where every loser's finish is published."),
        *[Call(f"Same-day final, judge {i + 1} of {len(finals)}", request["params"],
               f"The top {FINAL_SIZE} of {day}. Each judge ranks the same group through its own "
               "lens, and Borda count merges them.")
          for i, request in enumerate(finals)],
        Call("Cross-day round", cross_day["params"],
             f"{day}'s survivors and the top {CROSS_DAY_TOP_N} of the two days before it. Cross-day "
             "prompts leave out the source stories. The cross-day final is the same three "
             "lensed judges without them."),
    ]
    return Page(
        "04-tournament-judge.md", "Tournament: the judge",
        "`Tournament/pipeline.py` · `build_ranking_request`. Each round is one Anthropic batch "
        "with a call per group of about fifteen headlines. `TelegramScoop/mini_tournament.py` "
        "ranks a /scoop's headlines with the same same-day prompts, sent synchronously.\n\n"
        "The system prompt ends with the exemplar cache as of the snapshot.",
        calls,
    )


def _shadow_page(m, snapshot: dict) -> Page:
    m.shadow.random = random.Random(0)
    pools = m.shadow._pools(m.shadow.load({}))
    first, *_ = m.shadow._requests(pools)
    pool = pools[first["custom_id"]]
    running_set = sum("ShadowRank" in item for item in snapshot["shadow_contenders"])
    return Page(
        "05-shadow-ranker.md", "Shadow ranker: the judge",
        "`ShadowRank/ranking.py` · `judge_prompt`, sent by `ShadowRank/pipeline.py`. Each update "
        f"sends {len(pools)} passes in one Anthropic batch. Every pass reads the same headlines "
        "in its own shuffled order, so only the first is shown.\n\n"
        "The pool replays the ranker's latest update before the snapshot: the headlines it "
        f"judged for the first time, beside the {running_set} others in the running set as it "
        f"stood at the snapshot. {pool.headline_count} headlines in {pool.group_count} angle groups.",
        [Call(f"Pass 1 of {len(pools)}", first["params"])],
    )


def _curation_page(m, snapshot: dict) -> Page:
    exemplar = snapshot["exemplar_cache"]["Headlines"][0]
    headline, original = exemplar["Headline"], exemplar.get("OriginalHeadline", "")
    instructions = snapshot["curation"]

    client = RecordingClient()
    m.curation._anthropic_client = client
    m.curation.gen_rationale(headline, original)
    m.curation.refine_rationale(headline, original, exemplar.get("Rationale", ""),
                                instructions["refine_instruction"])
    m.curation.alter_headline(headline, original, instructions["alter_instruction"])
    rationale, refine, alter = client.requests
    return Page(
        "06-curation.md", "Curation: rationales and edits",
        "`lib/curation.py`. Opus first, Sonnet when Opus refuses. All three run on the newest "
        "headline in the exemplar cache; the editor's instructions are examples.",
        [
            Call("Why an outstanding headline works", rationale,
                 "Grading a headline 🔥 in Telegram, or `o` in `news curate`."),
            Call("Refine a rationale", refine, "Replying to the bot's rationale in Telegram."),
            Call("Alter a headline", alter, "`/alter` in Telegram."),
        ],
    )


def _scoop_editor_page(m, snapshot: dict) -> Page:
    scoop = snapshot["scoop"]
    client = RecordingClient([
        tool_use_reply("search_news", scoop["search"]),
        text_reply('{"picks": [], "close_calls": []}'),
    ])
    newsdata = types.SimpleNamespace(fetch_by_query=lambda query, title_only: {"results": scoop["results"]})
    m.scoop_editor.assign(scoop["request"], client, newsdata, scoop["unwritten"], scoop["unavailable"],
                          m.scoop.MAX_SEARCH_STORIES, _snapshot_date(snapshot))
    return Page(
        "07-scoop-editor.md", "Telegram /scoop: the editor",
        "`TelegramScoop/editor.py` · `assign`. A /scoop request starts a conversation: the "
        "editor searches newsdata.io with its tool, up to four times, then answers with its "
        "picks. Each turn resends the whole conversation; shown here is the turn after one search.\n\n"
        "The request asks about the subject the most headlines mentioned that day, and the "
        "search results are the stories Fetch filed on it, standing in for a live search.",
        [Call("After one search", client.requests[-1])],
    )


def _article_page(m, snapshot: dict) -> Page:
    page = snapshot.get("article_page")
    text = page["text"] if page else (
        "(No article page in the snapshot yet. Run `news prompts --refresh` somewhere that "
        "can reach news sites.)")
    client = RecordingClient([text_reply("{}")])
    m.article.get_anthropic_client = lambda: client
    m.article._extract_article(text)
    source = f"The page is {page['url']}." if page else ""
    return Page(
        "08-scoop-article.md", "Telegram: reading an article link",
        "`TelegramScoop/article.py` · `_extract_article`. A bare link posted to the channel "
        "(anything but nytimes.com) is downloaded, and the model finds the article in the "
        f"page's visible text, navigation and all. {source}".rstrip(),
        [Call("Find the article", client.requests[0])],
    )


def _candidate(m, story: dict, pinned: bool):
    newsdata_story = {"title": story["Title"], "description": story.get("Description") or "",
                      "source_id": story.get("Source")}
    return m.fetch_editor.Candidate(story=newsdata_story, label=story["FetchCategory"], pinned=pinned)


def _brainstorm_result(angles: list) -> dict:
    return {"text": json.dumps([{**angle, "keywords": []} for angle in angles]),
            "usage": {}, "via": "snapshot"}


def _refs(headlines: list) -> list:
    return [{"day": h["YearMonthDay"], "id": h["HeadlineId"]} for h in headlines]


def _snapshot_date(snapshot: dict) -> datetime.date:
    return datetime.datetime.fromisoformat(snapshot["taken_at"]).date()


# ---------------------------------------------------------------------------
# Markdown
# ---------------------------------------------------------------------------

def render_page(page: Page) -> str:
    sections = [f"# {page.title}", page.intro]
    previous_system = None
    for call in page.calls:
        sections.append(f"## {call.title}")
        if call.note:
            sections.append(call.note)
        sections.append(_settings(call.params))
        system = _system_text(call.params.get("system"))
        if system:
            sections.append("### System" + _cache_marker(call.params["system"]))
            sections.append("Same as above." if system == previous_system else _fence(system))
        previous_system = system
        if call.params.get("tools"):
            sections.append("### Tools")
            sections.append(_fence(json.dumps(call.params["tools"], indent=2, ensure_ascii=False), "json"))
        for message in call.params["messages"]:
            sections.append(f"### {message['role'].title()}")
            sections.extend(_content(message["content"]))
    return "\n\n".join(sections) + "\n"


def _settings(params: dict) -> str:
    return "\n".join(f"- {key}: `{value if isinstance(value, str) else json.dumps(value)}`"
                     for key, value in params.items() if key not in ("system", "messages", "tools"))


def _system_text(system) -> str:
    if isinstance(system, list):
        return "\n\n".join(block["text"] for block in system)
    return system or ""


def _cache_marker(system) -> str:
    if isinstance(system, list) and any("cache_control" in block for block in system):
        return " (cached)"
    return ""


def _content(content) -> list:
    if isinstance(content, str):
        return [_fence(content)]
    sections = []
    for block in content:
        kind = _field(block, "type")
        if kind == "text":
            sections.append(_fence(_field(block, "text")))
        elif kind == "tool_use":
            sections.append(f"Calls `{_field(block, 'name')}` with "
                            f"`{json.dumps(_field(block, 'input'), ensure_ascii=False)}`")
        elif kind == "tool_result":
            sections.append("Tool result (error):" if _field(block, "is_error") else "Tool result:")
            sections.append(_fence(_field(block, "content")))
    return sections


def _field(block, name: str):
    return block.get(name) if isinstance(block, dict) else getattr(block, name, None)


def _fence(text: str, language: str = "text") -> str:
    fence = "~~~~"
    while fence in text:
        fence += "~"
    return f"{fence}{language}\n{text}\n{fence}"


# ---------------------------------------------------------------------------
# Stand-ins for Anthropic and AWS
# ---------------------------------------------------------------------------

class RecordingClient:
    """Stands in for anthropic.Anthropic: records every request and answers
    from a script of replies, then with an empty JSON list."""

    def __init__(self, replies=()):
        self.requests = []
        self._replies = list(replies)
        self.messages = types.SimpleNamespace(create=self._create)
        self.beta = types.SimpleNamespace(messages=self.messages)

    def _create(self, **params):
        self.requests.append({**params, "messages": list(params["messages"])})
        return self._replies.pop(0) if self._replies else text_reply("[]")


def text_reply(text: str):
    return _message([types.SimpleNamespace(type="text", text=text)], "end_turn")


def tool_use_reply(name: str, tool_input: dict):
    block = types.SimpleNamespace(type="tool_use", id="toolu_snapshot", name=name, input=tool_input)
    return _message([block], "tool_use")


def _message(content: list, stop_reason: str):
    return types.SimpleNamespace(content=content, stop_reason=stop_reason)


class _Key:
    def __init__(self, name):
        self.name = name

    def eq(self, value):
        return types.SimpleNamespace(name=self.name, value=value)


class _SnapshotTable:
    """Answers the DynamoDB reads prompt builders make: headlines by day and
    the exemplar cache."""

    def __init__(self, snapshot: dict):
        self._exemplar_cache = snapshot["exemplar_cache"]
        merged = {}
        for headline in [*snapshot["random_group"], *snapshot["shadow_contenders"],
                         *(h for day in snapshot["top_ranked"].values() for h in day)]:
            key = (headline["YearMonthDay"], headline["HeadlineId"])
            merged[key] = {**merged.get(key, {}), **headline}
        self._headlines_by_day = {}
        for headline in merged.values():
            self._headlines_by_day.setdefault(headline["YearMonthDay"], []).append(headline)

    def get_item(self, Key):
        return {"Item": self._exemplar_cache} if Key == EXEMPLAR_CACHE_KEY else {}

    def query(self, KeyConditionExpression, **kwargs):
        return {"Items": self._headlines_by_day.get(KeyConditionExpression.value, [])}


@contextlib.contextmanager
def _stubbed_backend(snapshot: dict):
    """The prompt-building modules, imported against stand-ins, with the
    clock stopped at the snapshot. Their output goes nowhere."""
    table = _SnapshotTable(snapshot)
    stubs = {
        "anthropic": _module("anthropic", Anthropic=lambda **kwargs: None),
        "boto3": _module("boto3", resource=lambda *args, **kwargs: types.SimpleNamespace(Table=lambda name: table),
                         client=lambda *args, **kwargs: types.SimpleNamespace()),
        "boto3.dynamodb": _module("boto3.dynamodb"),
        "boto3.dynamodb.conditions": _module("boto3.dynamodb.conditions", Key=_Key, Attr=_Key),
        "botocore": _module("botocore"),
        "botocore.exceptions": _module("botocore.exceptions", ClientError=Exception),
        "dynamodb_json": _module("dynamodb_json", json_util=None),
        "langfuse": _module("langfuse", observe=lambda *args, **kwargs: (lambda f: f),
                            get_client=lambda: mock.MagicMock()),
        "lib.ssm_secrets": _module("lib.ssm_secrets", get_secret=lambda name: "snapshot"),
        "requests": _module("requests", RequestException=Exception),
    }
    with mock.patch.dict(sys.modules, stubs), \
            mock.patch.dict(os.environ, {"TELEGRAM_CHAT_ID": "@snapshot"}), \
            mock.patch.object(sys, "path", [str(BACKEND), *sys.path]), \
            contextlib.redirect_stdout(io.StringIO()):
        _forget_backend_modules(keep=stubs)
        modules = types.SimpleNamespace(**{name: importlib.import_module(path) for name, path in MODULES.items()})
        clock = _stopped_clock(datetime.datetime.fromisoformat(snapshot["taken_at"]))
        modules.pipeline.datetime = clock
        modules.shadow.datetime = clock
        yield modules


def _forget_backend_modules(keep: dict):
    """So the backend imports fresh against the stand-ins, whatever an
    earlier import left behind."""
    packages = {path.split(".")[0] for path in MODULES.values()}
    for name in list(sys.modules):
        if name.split(".")[0] in packages and name not in keep:
            del sys.modules[name]


def _stopped_clock(now: datetime.datetime):
    class StoppedDatetime(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    return types.SimpleNamespace(datetime=StoppedDatetime, timedelta=datetime.timedelta, UTC=datetime.UTC)


def _module(name: str, **attributes):
    module = types.ModuleType(name)
    module.__dict__.update(attributes)
    return module


if __name__ == "__main__":
    main()
