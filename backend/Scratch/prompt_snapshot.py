"""Snapshot the prod data render_prompts.py fills the prompts with.

Read-only: a day of filed stories, the judge's top headlines for the last few
days, a random judging group, the shadow ranker's latest update, the
exemplar cache, random words, the stories waiting for a /scoop and one
article page. About 2 MB over the wire.
"""

import datetime
import decimal
import random
import re
import urllib.request
from collections import defaultdict
from zoneinfo import ZoneInfo

import boto3
from boto3.dynamodb.conditions import Attr, Key

from lib.stories_repository import MASHUP_FETCH_CATEGORY, MASHUP_SOURCE_FETCH_CATEGORY
from ShadowRank import ranking
from Subvert.subvert import pipeline_story
from TelegramScoop import page

REGION = "us-east-2"
NEW_YORK = ZoneInfo("America/New_York")
RANKED_DAYS = 4
TOP_RANKED_PER_DAY = 20
RANDOM_GROUP_SIZE = 15
RANDOM_WORDS = 16
SCOOP_DAYS = 2
SEARCH_RESULTS = 10
MIN_SUBJECT_CHARS = 4
ARTICLE_ATTEMPTS = 5
MIN_ARTICLE_CHARS = 500

STORY_FIELDS = ["YearMonthDay", "Title", "Description", "Source", "FetchCategory", "Category",
                "Keywords", "EditorNote", "SourceStories", "StoryId", "Url", "ImageUrl",
                "RetrievedTime"]
HEADLINE_FIELDS = ["YearMonthDay", "HeadlineId", "Headline", "OriginalHeadline", "Rank",
                   "CrossDayRank", "Survived", "StoryId", "Angle", "AngleSetup"]
SHADOW_FIELDS = ["YearMonthDay", "HeadlineId", "Headline", "StoryId", "Angle", "CreateTime",
                 "ShadowSeenAt", "ShadowRank", "ShadowFailedBatches", "Deferred"]

REFINE_INSTRUCTION = "say why the pun only works out loud, and cut the rest down"
ALTER_INSTRUCTION = "make it shorter without losing the pun"

_dynamo = boto3.resource("dynamodb", region_name=REGION)
_stories = _dynamo.Table("Stories")
_headlines = _dynamo.Table("SubvertedHeadlines")


def take_snapshot(previous: dict) -> dict:
    now = datetime.datetime.now(NEW_YORK).replace(microsecond=0)
    ranked_days = [_day_key(now.date() - datetime.timedelta(days=n)) for n in range(1, RANKED_DAYS + 1)]
    day = ranked_days[0]
    stories = _query(_stories, day, STORY_FIELDS)
    day_headlines = _query(_headlines, day, ["HeadlineId", "StoryId", "Angle", "AngleSetup"])
    angles = _angles_by_story(day_headlines)
    single = _featured_story(stories, angles, mashup=False)
    mashup = _featured_story(stories, angles, mashup=True)
    return _plain({
        "taken_at": now.isoformat(),
        "day": day,
        "stories": stories,
        "featured": [{"story": story, "angles": angles[story["StoryId"]]} for story in (single, mashup)],
        "random_words": _random_words(),
        "exemplar_cache": _headlines.get_item(Key={"YearMonthDay": "META",
                                                    "HeadlineId": "outstanding_exemplars"})["Item"],
        "top_ranked": {d: _top_ranked(d) for d in ranked_days},
        "random_group": _random_group(day),
        "day_headline_count": len(day_headlines),
        "shadow_contenders": _shadow_contenders(now),
        "scoop": _scoop(now.date(), stories),
        "article_page": _article_page(stories, previous.get("article_page")),
        "curation": {"refine_instruction": REFINE_INSTRUCTION, "alter_instruction": ALTER_INSTRUCTION},
    })


def _angles_by_story(headlines: list) -> dict:
    """Each story's angles, by name and setup. Headlines don't keep an
    angle's keywords."""
    setups = defaultdict(dict)
    for headline in headlines:
        if headline.get("StoryId") and headline.get("Angle"):
            setups[headline["StoryId"]].setdefault(headline["Angle"], headline.get("AngleSetup", ""))
    return {story_id: [{"angle_name": name, "setup": setup} for name, setup in by_name.items()]
            for story_id, by_name in setups.items()}


def _featured_story(stories: list, angles: dict, mashup: bool) -> dict:
    """The first story of its kind the writers wrote up, with an editor's note
    and, for a single story, entity hints."""
    for story in sorted(stories, key=lambda s: s["Title"]):
        is_mashup = story.get("FetchCategory") == MASHUP_FETCH_CATEGORY
        if is_mashup != mashup or not story.get("EditorNote") or story.get("StoryId") not in angles:
            continue
        if mashup or pipeline_story(story)["entity_hints"]:
            return story
    raise RuntimeError(f"No {'mashup' if mashup else 'single story'} the writers took up fits")


def _top_ranked(day: str) -> list:
    ranked = _query(_headlines, day, HEADLINE_FIELDS, FilterExpression=Attr("Rank").exists())
    return sorted(ranked, key=lambda h: h["Rank"])[:TOP_RANKED_PER_DAY]


def _random_group(day: str) -> list:
    """HeadlineIds are hashes, so the first few by id are a random draw."""
    projection, names = _projection(HEADLINE_FIELDS)
    return _headlines.query(KeyConditionExpression=Key("YearMonthDay").eq(day),
                            ProjectionExpression=projection, ExpressionAttributeNames=names,
                            Limit=RANDOM_GROUP_SIZE)["Items"]


def _shadow_contenders(now: datetime.datetime) -> list:
    """The items of the shadow ranker's latest update, replayed: the
    headlines it judged for the first time go back to unjudged, beside the
    rest of the running set as it stands now."""
    utc_now = now.astimezone(datetime.UTC).replace(tzinfo=None)
    window_start = ranking.window_start(utc_now)
    days = [_day_key(now.date() - datetime.timedelta(days=n)) for n in range(ranking.WINDOW_HOURS // 24 + 2)]
    in_window = [item for day in days
                 for item in _query(_headlines, day, SHADOW_FIELDS,
                                    FilterExpression=Attr("CreateTime").gte(window_start))]
    latest_update = max(item["ShadowSeenAt"] for item in in_window if "ShadowSeenAt" in item)
    replayed = [_unjudged(item) if item.get("ShadowSeenAt") == latest_update else item for item in in_window]
    contenders = ranking.contenders([ranking.headline_from_item(item) for item in replayed], utc_now)
    keys = {(h["day"], h["id"]) for h in contenders}
    return [item for item in replayed if (item["YearMonthDay"], item["HeadlineId"]) in keys]


def _unjudged(item: dict) -> dict:
    judgment = ("ShadowSeenAt", "ShadowRank", "ShadowFailedBatches")
    return {field: value for field, value in item.items() if field not in judgment}


def _random_words() -> list:
    words = _dynamo.Table("Words").scan(ProjectionExpression="Word")["Items"]
    return random.sample([w["Word"] for w in words], RANDOM_WORDS)


def _scoop(today: datetime.date, stories: list) -> dict:
    """A /scoop request about the day's most-covered subject, what's waiting
    for one, and the day's stories on that subject standing in for a
    newsdata.io search, which needs a key only the Lambdas can read."""
    singles = [s for s in stories
               if s.get("FetchCategory") not in (MASHUP_FETCH_CATEGORY, MASHUP_SOURCE_FETCH_CATEGORY)]
    subject = _most_covered_subject(singles)
    days = [_day_key(today - datetime.timedelta(days=n)) for n in range(SCOOP_DAYS)]
    filed = [s for day in days for s in _query(_stories, day, STORY_FIELDS)
             if s.get("StoryId") and s.get("FetchCategory") != MASHUP_SOURCE_FETCH_CATEGORY]
    written = {h["StoryId"] for day in days for h in _query(_headlines, day, ["StoryId"]) if "StoryId" in h}
    return {
        "request": f"find something about {subject}",
        "search": {"query": f'"{subject}"', "title_only": True},
        "results": [_newsdata_result(s) for s in singles
                    if _mentions(s["Title"], subject)][:SEARCH_RESULTS],
        "unwritten": [s for s in filed if s["StoryId"] not in written and s.get("ImageUrl")],
        "unavailable": {s["Title"]: "the paper already ran it" for s in filed if s["StoryId"] in written},
    }


def _most_covered_subject(stories: list) -> str:
    """The entity hint that turns up in the most headlines."""
    hints = {hint for s in stories for hint in pipeline_story(s)["entity_hints"]
             if len(hint) >= MIN_SUBJECT_CHARS}
    return max(sorted(hints), key=lambda hint: sum(_mentions(s["Title"], hint) for s in stories))


def _mentions(text: str, subject: str) -> bool:
    return re.search(rf"\b{re.escape(subject)}\b", text, re.IGNORECASE) is not None


def _newsdata_result(story: dict) -> dict:
    return {"title": story["Title"], "source_id": story.get("Source"),
            "description": story.get("Description"), "link": story.get("Url"),
            "image_url": story.get("ImageUrl")}


def _article_page(stories: list, previous_page):
    """A real article page's visible text, the way /scoop reads a link. When
    no page can be read, the previous snapshot's page stays."""
    urls = [s["Url"] for s in stories if s.get("Url") and "nytimes.com" not in s["Url"]]
    for url in urls[:ARTICLE_ATTEMPTS]:
        try:
            text = page.visible_text(_download(url))
        except OSError as e:
            print(f"  couldn't read {url} ({e})")
            continue
        if len(text) >= MIN_ARTICLE_CHARS:
            return {"url": url, "text": text}
    print(f"WARNING: none of {ARTICLE_ATTEMPTS} article pages could be read; "
          f"keeping the previous snapshot's page ({(previous_page or {}).get('url', 'none')}).")
    return previous_page


def _download(url: str) -> str:
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(request, timeout=20) as response:
        return response.read().decode(response.headers.get_content_charset() or "utf-8", errors="replace")


def _query(table, day: str, fields: list, **kwargs) -> list:
    projection, names = _projection(fields)
    kwargs = {"KeyConditionExpression": Key("YearMonthDay").eq(day),
              "ProjectionExpression": projection, "ExpressionAttributeNames": names, **kwargs}
    response = table.query(**kwargs)
    items = response["Items"]
    while "LastEvaluatedKey" in response:
        response = table.query(**kwargs, ExclusiveStartKey=response["LastEvaluatedKey"])
        items.extend(response["Items"])
    return items


def _projection(fields: list) -> tuple:
    """Every field goes through a placeholder, since some are reserved words."""
    return ", ".join(f"#{f}" for f in fields), {f"#{f}": f for f in fields}


def _day_key(day: datetime.date) -> str:
    return day.strftime("%Y%m%d")


def _plain(value):
    """DynamoDB's Decimals as JSON numbers and its sets as sorted lists."""
    if isinstance(value, set):
        return sorted(_plain(v) for v in value)
    if isinstance(value, decimal.Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value
