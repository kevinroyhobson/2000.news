"""
How the shadow ranker judges: which headlines are in contention, how a judge
sees them, and how the judges' picks merge into one running set.

The running set holds the best headlines written in the last WINDOW_HOURS.
Each update, a panel of judges reads that set plus the newly written
headlines, grouped by joke angle and stripped of their source stories, and
each picks the KEEP_COUNT best, ranking its top TOP_COUNT. The passes merge
into the next running set, so a headline any judge keeps survives the others
passing on it. Panel judges can be different models, so the set holds more
than one taste.

A final round then orders the front page: every headline any panel judge
ranked in its top TOP_COUNT is a finalist, each final judge ranks the
FINAL_COUNT best, and those lead the running set in merged order.

Free of AWS so it can be tested on its own; ShadowRank/pipeline.py does the
reading, batching and writing.
"""

import datetime
import math
import random
import string
from collections import defaultdict
from dataclasses import dataclass

from lib.llm_json import parse_json_response

WINDOW_HOURS = 72
KEEP_COUNT = 64
TOP_COUNT = 24
FINAL_COUNT = 10
# A fetch writes about 22 stories, so one update normally covers a whole
# fetch, and a backlog drains over several updates instead of one huge pool.
MAX_NEW_STORIES = 25
# Room for long deliberation over a few hundred headlines; only generated
# tokens are billed.
MAX_TOKENS = 64000
# Headlines in this many failed updates are given up on, because a pool the
# judge won't rank (say, a refusal over one dark headline) fails the same way
# every time.
MAX_FAILED_UPDATES = 2


class UnusableRanking(Exception):
    """A judge's reply held no ranking to use. Asking again would buy the same
    answer at full price, so the run fails instead of retrying."""


@dataclass
class Pool:
    """One judge's view of the contenders: the text it reads, and what each
    label in that text refers to."""
    text: str
    # label -> (angle group index, (day, headline id))
    labels: dict
    group_count: int

    @property
    def headline_count(self) -> int:
        return len(self.labels)

    @property
    def keep_count(self) -> int:
        return min(KEEP_COUNT, self.group_count)

    @property
    def top_count(self) -> int:
        return min(TOP_COUNT, self.keep_count)


@dataclass
class Picks:
    """One judge's choices as (angle group index, (day, headline id))."""
    top: list   # best first
    rest: list  # unordered


def ranker_version(panel: list, final_judges: list) -> str:
    """Names the judges, so changing the panel or the final changes the
    version: "panel fable-5-2 x2, opus-5-5; final fable-5-2, opus-5-5"."""
    return f"panel {_judge_tally(panel)}; final {_judge_tally(final_judges)}"


def _judge_tally(models: list) -> str:
    counts = {}
    for model in models:
        name = model.removeprefix("claude-")
        counts[name] = counts.get(name, 0) + 1
    return ", ".join(name if n == 1 else f"{name} x{n}" for name, n in counts.items())


def headline_from_item(item: dict) -> dict:
    """A SubvertedHeadlines item in the shape the ranker works with. Angle
    and StoryId can be stored as null, so they fall back to empty strings to
    keep group keys comparable."""
    return {
        "day": item["YearMonthDay"],
        "id": item["HeadlineId"],
        "headline": item["Headline"],
        "story_id": item.get("StoryId") or "",
        "angle": item.get("Angle") or "",
        "create_time": item.get("CreateTime") or "",
        "seen": "ShadowSeenAt" in item,
        "shadow_rank": int(item["ShadowRank"]) if "ShadowRank" in item else None,
        "failed_updates": len(item.get("ShadowFailedBatches") or ()),
        "deferred": item.get("Deferred", False),
    }


def window_start(now: datetime.datetime) -> str:
    """The oldest CreateTime still in contention. CreateTime is a naive UTC
    ISO string, so now is naive UTC too and the two compare as strings."""
    return (now - datetime.timedelta(hours=WINDOW_HOURS)).isoformat()


def in_window(headlines: list, now: datetime.datetime) -> list:
    start = window_start(now)
    return [h for h in headlines if h["create_time"] >= start]


def unjudged(headlines: list) -> list:
    """Headlines the ranker still owes a judgment: never judged, and not
    given up on after failed updates."""
    return [h for h in headlines
            if not h["seen"] and h["failed_updates"] < MAX_FAILED_UPDATES]


def contenders(headlines: list, now: datetime.datetime) -> list:
    """The running set plus the unjudged headlines of up to MAX_NEW_STORIES
    stories, oldest stories first, all from the window."""
    recent = in_window(headlines, now)
    running_set = [h for h in recent if h["shadow_rank"] is not None]
    return running_set + _oldest_stories(unjudged(recent), MAX_NEW_STORIES)


def awaiting_judgment(headlines: list, now: datetime.datetime) -> list:
    """Unjudged headlines that should start an update. Headlines written on
    demand (Deferred) wait for the next update a scheduled fetch starts."""
    return [h for h in unjudged(in_window(headlines, now)) if not h["deferred"]]


def _oldest_stories(headlines: list, limit: int) -> list:
    stories = defaultdict(list)
    for h in headlines:
        stories[(h["day"], h["story_id"])].append(h)
    oldest_first = sorted(stories.values(),
                          key=lambda story: min(h["create_time"] for h in story))
    return [h for story in oldest_first[:limit] for h in story]


def group_by_angle(headlines: list) -> list:
    """Versions of one joke angle share a group, so a judge keeps at most one
    phrasing of each joke."""
    groups = defaultdict(list)
    for h in headlines:
        groups[(h["day"], h["story_id"], h["angle"])].append(h)
    return [sorted(group, key=lambda h: h["id"])
            for _, group in sorted(groups.items())]


def build_pool(groups: list, seed: int) -> Pool:
    """Lay the groups and their versions out in a seeded random order under
    short labels: group g7 holds versions g7a and g7b. The same seed rebuilds
    the same pool, so a submitted request can be rebuilt exactly."""
    rng = random.Random(seed)
    order = list(range(len(groups)))
    rng.shuffle(order)
    lines = []
    labels = {}
    for position, group_index in enumerate(order):
        group_label = f"g{position}"
        lines.append(f"[{group_label}]")
        versions = list(groups[group_index])
        rng.shuffle(versions)
        for version, h in enumerate(versions):
            label = group_label + _version_letters(version)
            labels[label] = (group_index, (h["day"], h["id"]))
            lines.append(f"  {label}: {h['headline']}")
    return Pool("\n".join(lines), labels, len(groups))


def _version_letters(version: int) -> str:
    """a-z, then aa, ab and on, so a group of any size keeps every version."""
    letters = ""
    version += 1
    while version:
        version, remainder = divmod(version - 1, 26)
        letters = string.ascii_lowercase[remainder] + letters
    return letters


def judge_prompt(pool: Pool) -> str:
    return f"""The front page keeps a running list of the best headlines. Below is everything in contention right now: {pool.headline_count} headlines in {pool.group_count} groups. Each [group] holds one or more versions of the same joke angle; a group with several versions is a set of alternate phrasings. You see only headlines, never the real stories: each one has to stand on its own.

<headlines>
{pool.text}
</headlines>

Choose the {pool.keep_count} best headlines.
- Take at most one version from any group: when a group has several, pick the best phrasing.
- One headline per joke across groups too: if two groups land the same punchline on the same subject, keep only the better one.
- Rank your top {pool.top_count} in order, best first. The rest can be in any order.
- Read every group before deciding. Group order is random and means nothing.

Reply with only a JSON object: {{"top": [{pool.top_count} ids, best first], "rest": [the other {pool.keep_count - pool.top_count} ids]}}"""


def judge_request(custom_id: str, pool: Pool, *, system_prompt: str,
                  model: str, effort: str) -> dict:
    return _request(custom_id, judge_prompt(pool), system_prompt=system_prompt,
                    model=model, effort=effort)


def _request(custom_id: str, prompt: str, *, system_prompt: str,
             model: str, effort: str) -> dict:
    return {
        "custom_id": custom_id,
        "params": {
            "model": model,
            "max_tokens": MAX_TOKENS,
            "system": [{
                "type": "text",
                "text": system_prompt,
                "cache_control": {"type": "ephemeral"},
            }],
            "messages": [{"role": "user", "content": prompt}],
            "output_config": {"effort": effort},
        },
    }


def parse_picks(reply_text: str, pool: Pool) -> Picks:
    """Map a judge's reply to its picks. Labels that aren't in the pool,
    repeats and second versions of an angle are ignored."""
    reply = parse_json_response(reply_text)
    if not isinstance(reply, dict) or not isinstance(reply.get("top"), list):
        raise UnusableRanking("no ranking in reply")
    rest_labels = reply.get("rest") if isinstance(reply.get("rest"), list) else []

    picked_groups = set()

    def resolve(labels: list) -> list:
        picks = []
        for label in labels:
            entry = pool.labels.get(str(label).strip())
            if entry is None or entry[0] in picked_groups:
                continue
            picked_groups.add(entry[0])
            picks.append(entry)
        return picks

    picks = Picks(top=resolve(reply["top"]), rest=resolve(rest_labels))
    if not picks.top:
        raise UnusableRanking("no usable ids in ranking")
    ignored = len(reply["top"]) + len(rest_labels) - len(picks.top) - len(picks.rest)
    if ignored:
        print(f"[shadow] Ignored {ignored} unknown, repeated or same-angle picks")
    return picks


def merge(passes: list) -> list:
    """The next running set, best first, as (day, headline id) keys.

    Every headline any pass picked is in it. A headline scores the sum of its
    positions across passes: the unordered rest share the middle position of
    their block, and a pass that left a headline out counts it one place
    below that pass's last pick. Where passes kept different versions of one
    angle, only the better-scored version stays."""
    positions = [_positions(picks) for picks in passes]
    picked = {entry for pass_positions in positions for entry in pass_positions}

    def score(entry):
        return sum(p.get(entry, len(p) + 1) for p in positions)

    def best_position(entry):
        return min(p.get(entry, math.inf) for p in positions)

    ranked = sorted(picked, key=lambda entry: (score(entry), best_position(entry), entry[1]))
    kept_groups = set()
    running_set = []
    for group_index, key in ranked:
        if group_index not in kept_groups:
            kept_groups.add(group_index)
            running_set.append(key)
    return running_set


def _positions(picks: Picks) -> dict:
    positions = {entry: place for place, entry in enumerate(picks.top, start=1)}
    rest_middle = len(picks.top) + (len(picks.rest) + 1) / 2
    positions.update({entry: rest_middle for entry in picks.rest})
    return positions


# --- the final round ------------------------------------------------------

@dataclass
class FinalPool:
    """One final judge's view of the finalists: the text it reads, and the
    (day, headline id) each label refers to."""
    text: str
    labels: dict

    @property
    def rank_count(self) -> int:
        return min(FINAL_COUNT, len(self.labels))


def finalists(passes: list, running_set: list) -> list:
    """Every headline of the running set that any panel judge ranked in its
    top, in running-set order. A headline only one judge loves sits low in
    the merged order, so this is what gets it in front of the final."""
    ranked_by_any = {key for picks in passes for _, key in picks.top}
    return [key for key in running_set if key in ranked_by_any]


def build_final_pool(headlines: list, seed: int) -> FinalPool:
    """The finalists in a seeded random order under labels f0, f1 and on,
    so a submitted request can be rebuilt exactly."""
    shuffled = list(headlines)
    random.Random(seed).shuffle(shuffled)
    labels = {f"f{n}": (h["day"], h["id"]) for n, h in enumerate(shuffled)}
    text = "\n".join(f"f{n}: {h['headline']}" for n, h in enumerate(shuffled))
    return FinalPool(text, labels)


def final_prompt(pool: FinalPool) -> str:
    return f"""These are the {len(pool.labels)} finalists for the front page: the headlines a panel of judges rated highest. You see only headlines, never the real stories: each one has to stand on its own.

<headlines>
{pool.text}
</headlines>

Choose the {pool.rank_count} best and rank them, best first.
- If two finalists land the same punchline on the same subject, rank only the better one.
- Read every finalist before deciding. Their order is random and means nothing.

Reply with only a JSON object: {{"top": [{pool.rank_count} ids, best first]}}"""


def final_request(custom_id: str, pool: FinalPool, *, system_prompt: str,
                  model: str, effort: str) -> dict:
    return _request(custom_id, final_prompt(pool), system_prompt=system_prompt,
                    model=model, effort=effort)


def parse_final(reply_text: str, pool: FinalPool) -> list:
    """A final judge's ranking as (day, headline id) keys, best first.
    Unknown and repeated labels are ignored."""
    reply = parse_json_response(reply_text)
    if not isinstance(reply, dict) or not isinstance(reply.get("top"), list):
        raise UnusableRanking("no ranking in final reply")
    ranking = []
    for label in reply["top"]:
        key = pool.labels.get(str(label).strip())
        if key is not None and key not in ranking:
            ranking.append(key)
    if not ranking:
        raise UnusableRanking("no usable ids in final ranking")
    return ranking[:pool.rank_count]


def front_page_order(final_rankings: list, running_set: list) -> list:
    """The running set with the final's FINAL_COUNT leaders first and
    everything else in merged order.

    Final judges merge by Borda count: a headline scores the sum of its
    places, and a judge that left it out counts it one place below that
    judge's last pick. Ties go to the better single place, then to the
    merged order."""
    places = [{key: place for place, key in enumerate(ranking, start=1)}
              for ranking in final_rankings]
    merged_position = {key: n for n, key in enumerate(running_set)}
    ranked = {key for judge in places for key in judge if key in merged_position}

    def score(key):
        return sum(judge.get(key, len(judge) + 1) for judge in places)

    def best_place(key):
        return min(judge.get(key, math.inf) for judge in places)

    leaders = sorted(ranked, key=lambda key: (score(key), best_place(key), merged_position[key]))
    leaders = leaders[:FINAL_COUNT]
    chosen = set(leaders)
    return leaders + [key for key in running_set if key not in chosen]
