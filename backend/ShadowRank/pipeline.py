"""
Shadow ranker pipeline Lambda: the task handler behind the ShadowRankPipeline
state machine. It runs beside the tournament as an experiment, ranking the
last 72 hours of headlines into a running set (see ranking.py) that nothing
on the site reads:

    load -> submit -> poll -> process                (panel: merge, write the running set)
         -> submit_final -> poll -> process_final    (final: order the front page)
         -> finalize                                 (release lock / self-restart)

Each round goes out as one Anthropic message batch, with no full-price
fallback and no fallback model. A round goes on with the judges that gave a
usable answer and logs the ones that didn't; a round where no judge did fails
the update, and its new headlines wait for the next one. Every task receives
{"action": ..., "state": {...}} and returns the updated state. State carries
headline references and one model and shuffle seed per judge, so each process
step rebuilds exactly the requests its submit sent; headline text is re-read
from DynamoDB rather than carried in state:

    {
      "lock_token": "...", "phase": "rank"|"final"|"skip",
      "groups": [[{"day": "20261203", "id": "1a2b3c4d"}, ...], ...],
      "passes": [{"model": "claude-fable-5-2", "seed": 123}, ...],
      "running_set": [{"day": ..., "id": ...}, ...],
      "finalists": [{"day": ..., "id": ...}, ...],
      "final_judges": [{"model": "claude-opus-5-5", "seed": 456}, ...],
      "batch": {batch_id, status, polls, timed_out}
    }

Headline attributes it writes:
- ShadowSeenAt: when the ranker first judged the headline.
- ShadowRank: the headline's place in the running set, 1 best. Places 1-24
  are the shadow front page. Removed once a headline drops out, or ages out
  while its day is still among the partitions read; older places can be stale.
- ShadowFailedBatches: the batches of failed updates the headline was new in,
  counting only failures where a judge answered and the answer was unusable.
  At ranking.MAX_FAILED_UPDATES the ranker gives up on it. A set keyed by
  batch, so a retried Process counts its update once.

It also keeps the META item shadow_rank_version, naming the panel and final
judges behind the current places, so grading can tell rankers apart.
"""

import datetime
import json
import os
import random
import uuid
from zoneinfo import ZoneInfo

import anthropic
import boto3
from boto3.dynamodb.conditions import Key
from langfuse import get_client, observe

from lib import pipeline_lock
from lib.anthropic_batches import check_batch_state, resolve_batch, submit_batch
from lib.judging import JUDGING_CRITERIA, load_exemplars_appendix
from lib.ssm_secrets import get_secret
from ShadowRank import alert, ranking

_headlines_table = boto3.resource("dynamodb").Table("SubvertedHeadlines")
_sfn = boto3.client("stepfunctions")
os.environ.setdefault("LANGFUSE_PUBLIC_KEY", get_secret("LANGFUSE_PUBLIC_KEY"))
os.environ.setdefault("LANGFUSE_SECRET_KEY", get_secret("LANGFUSE_SECRET_KEY"))
os.environ.setdefault("LANGFUSE_HOST", "https://us.cloud.langfuse.com")
langfuse = get_client()


def _models(setting: str) -> list:
    return [model.strip() for model in setting.split(",") if model.strip()]


PANEL = _models(os.getenv("SHADOW_RANK_PANEL",
                          "claude-fable-5-2,claude-fable-5-2,claude-opus-5-5"))
FINAL_JUDGES = _models(os.getenv("SHADOW_RANK_FINAL_JUDGES",
                                 "claude-fable-5-2,claude-opus-5-5"))
EFFORT = os.getenv("SHADOW_RANK_EFFORT", "high")

VERSION_KEY = {"YearMonthDay": "META", "HeadlineId": "shadow_rank_version"}

# The tournament judges by the same criteria and exemplars, so the two
# rankings differ in how they rank, not in what they look for.
SYSTEM_PROMPT = JUDGING_CRITERIA + load_exemplars_appendix(_headlines_table)

# Day partitions that can hold a headline written inside the window, plus one
# older day so headlines that aged out of the window lose their ShadowRank.
_PARTITIONS_READ = ranking.WINDOW_HOURS // 24 + 2


class UnansweredPass(Exception):
    """The batch never answered a judge: canceled, expired, errored or
    missing. That says nothing about the pool, so it counts no strike."""

_anthropic_client = None


def get_anthropic_client():
    global _anthropic_client
    if _anthropic_client is None:
        _anthropic_client = anthropic.Anthropic(api_key=get_secret("ANTHROPIC_API_KEY"))
    return _anthropic_client


@observe()
def handler(event, context):
    action = event["action"]
    state = event["state"]
    print(f"[shadow-rank] action={action}, phase={state.get('phase')}")
    try:
        if action == "load":
            return load(state)
        if action == "submit":
            return submit(state)
        if action == "check_batch":
            # Each poll also extends the lock, so it only expires if the
            # execution dies.
            pipeline_lock.refresh(pipeline_lock.SHADOW_RANK, state["lock_token"])
            return check_batch_state(get_anthropic_client(), state)
        if action == "process":
            return process(state)
        if action == "submit_final":
            return submit_final(state)
        if action == "process_final":
            return process_final(state)
        if action == "finalize":
            return finalize(state)
        if action == "abort":
            return abort(state)
        raise ValueError(f"Unknown action: {action}")
    finally:
        langfuse.flush()


def load(state: dict) -> dict:
    contenders = ranking.contenders(_recent_headlines(), _utc_now())
    new_count = len(ranking.unjudged(contenders))
    if not new_count:
        print("No unjudged headlines — skipping")
        return {**state, "phase": "skip"}

    groups = ranking.group_by_angle(contenders)
    print(f"Ranking {len(contenders)} headlines ({new_count} new) "
          f"in {len(groups)} angle groups")
    return {
        **state,
        "phase": "rank",
        "groups": [_refs(group) for group in groups],
        "passes": _seeded(PANEL),
    }


def submit(state: dict) -> dict:
    requests = [request for request, _ in _panel(state)]
    return {**state, "batch": submit_batch(get_anthropic_client(), requests)}


def process(state: dict) -> dict:
    """Merge the panel's picks into the next running set, write it, and name
    the finalists for the final round."""
    panel = _panel(state)
    passes, failures = _answers(state["batch"], panel, ranking.parse_picks)
    if not passes:
        _fail_update(state, failures)
    _log_missing_judges("panel", failures, answered=len(passes), asked=len(panel))

    running_set = ranking.merge(passes)
    _write_running_set(state["groups"], running_set)
    _record_version()
    finalists = ranking.finalists(passes, running_set)
    print(f"Running set: {len(running_set)} headlines, {len(finalists)} finalists")
    return {
        **state,
        "running_set": _refs_of(running_set),
        "finalists": _refs_of(finalists),
        "final_count": len(finalists),
        "final_judges": _seeded(FINAL_JUDGES),
    }


def submit_final(state: dict) -> dict:
    requests = [request for request, _ in _final(state)]
    return {**state, "phase": "final", "batch": submit_batch(get_anthropic_client(), requests)}


def process_final(state: dict) -> dict:
    """Put the final's leaders at the top of the running set. The running set
    is already written, so a final that fails leaves it in merged order."""
    final = _final(state)
    rankings, failures = _answers(state["batch"], final, ranking.parse_final)
    if not rankings:
        raise _most_telling(failures)
    _log_missing_judges("final", failures, answered=len(rankings), asked=len(final))

    running_set = _keys(state["running_set"])
    order = ranking.front_page_order(rankings, running_set)
    _write_new_places(running_set, order)
    print(f"Front page leaders: {[key[1] for key in order[:ranking.FINAL_COUNT]]}")
    return state


def finalize(state: dict) -> dict:
    """Release the lock, then start a fresh execution if unjudged headlines
    remain: ones past this update's story cap, or ones whose stream events
    found the lock held and left them to this run."""
    pipeline_lock.release(pipeline_lock.SHADOW_RANK, state["lock_token"])

    if not ranking.awaiting_judgment(_recent_headlines(), _utc_now()):
        return {**state, "rerun": False}

    lock_token = pipeline_lock.acquire(pipeline_lock.SHADOW_RANK)
    if lock_token is None:
        return {**state, "rerun": False}

    try:
        execution = _sfn.start_execution(
            stateMachineArn=os.environ["SHADOW_RANK_STATE_MACHINE_ARN"],
            name=f"rerun-{uuid.uuid4().hex[:8]}",
            input=json.dumps({"lock_token": lock_token}),
        )
    except Exception:
        pipeline_lock.release(pipeline_lock.SHADOW_RANK, lock_token)
        raise
    print(f"Unjudged headlines remain — started {execution['executionArn']}")
    return {**state, "rerun": True}


def abort(state: dict) -> dict:
    """Catch-path cleanup: release the lock so the next stream event can
    start a fresh run immediately, then post the failure to the channel."""
    lock_token = state.get("lock_token")
    if lock_token:
        pipeline_lock.release(pipeline_lock.SHADOW_RANK, lock_token)
        print(f"Released shadow rank lock after pipeline failure: {state.get('error', {})}")
    alert.post_failure(state.get("error") or {})
    return state


def _seeded(models: list) -> list:
    return [{"model": model, "seed": random.randrange(2 ** 32)} for model in models]


def _panel(state: dict) -> list:
    """Each panel judge's (request, pool), rebuilt from state."""
    groups = _with_text(state["groups"])
    panel = []
    for n, judge in enumerate(state["passes"]):
        pool = ranking.build_pool(groups, judge["seed"])
        request = ranking.judge_request(f"pass{n}", pool, system_prompt=SYSTEM_PROMPT,
                                        model=judge["model"], effort=EFFORT)
        panel.append((request, pool))
    return panel


def _final(state: dict) -> list:
    """Each final judge's (request, pool), rebuilt from state."""
    [finalists] = _with_text([state["finalists"]])
    final = []
    for n, judge in enumerate(state["final_judges"]):
        pool = ranking.build_final_pool(finalists, judge["seed"])
        request = ranking.final_request(f"final{n}", pool, system_prompt=SYSTEM_PROMPT,
                                        model=judge["model"], effort=EFFORT)
        final.append((request, pool))
    return final


def _answers(batch: dict, judges: list, parse) -> tuple:
    """Each judge's parsed answer, and the failures of those without one."""
    requests = [request for request, _ in judges]
    results = resolve_batch(get_anthropic_client(), batch, requests, sync_fallback=False)
    answers, failures = [], []
    for request, pool in judges:
        try:
            answers.append(_judged(request, pool, results[request["custom_id"]], parse))
        except (ranking.UnusableRanking, UnansweredPass) as failure:
            failures.append(failure)
    return answers, failures


def _judged(request: dict, pool, result: dict, parse):
    custom_id = request["custom_id"]
    model = request["params"]["model"]
    if "error" in result:
        failure = ranking.UnusableRanking if result["answered"] else UnansweredPass
        raise failure(f"{custom_id} ({model}): {result['error']}")
    _log_generation(request["params"], result, metadata={
        "pass": custom_id, "model": model, "via": result["via"],
        "headlines": len(pool.labels),
    })
    try:
        answer = parse(result["text"], pool)
    except ranking.UnusableRanking as failure:
        print(f"[shadow-rank] {custom_id} reply: {result['text'][:300]!r}")
        raise ranking.UnusableRanking(f"{custom_id} ({model}): {failure}") from failure
    print(f"[shadow-rank] {custom_id} ({model}) via {result['via']}: "
          f"{len(pool.labels)} headlines, usage {result['usage']}")
    return answer


@observe(as_type="generation")
def _log_generation(params: dict, result: dict, metadata: dict):
    langfuse.update_current_generation(
        model=params["model"],
        input=[{"role": "system", "content": SYSTEM_PROMPT}, *params["messages"]],
        output=result["text"],
        usage_details=result["usage"],
        metadata=metadata,
    )


def _log_missing_judges(round_name: str, failures: list, *, answered: int, asked: int):
    if failures:
        print(f"[shadow-rank] {round_name} went on with {answered} of {asked} judges; "
              f"missing: {'; '.join(str(failure) for failure in failures)}")


def _most_telling(failures: list) -> Exception:
    """A judge that answered unusably says something about the pool, so it
    is the failure to raise, whichever judge it was."""
    unusable = [f for f in failures if isinstance(f, ranking.UnusableRanking)]
    return (unusable or failures)[0]


def _fail_update(state: dict, failures: list):
    """No panel judge gave a usable answer. One that answered unusably
    strikes the new headlines, because a pool the judges won't rank fails the
    same way every time."""
    failure = _most_telling(failures)
    if isinstance(failure, ranking.UnusableRanking):
        _record_failed_update(state["groups"], state["batch"]["batch_id"])
    raise failure


def _record_failed_update(groups: list, batch_id: str):
    """Strike the update's new headlines once for this batch. At
    ranking.MAX_FAILED_UPDATES strikes the ranker gives up on them."""
    contender_keys = {(ref["day"], ref["id"]) for group in groups for ref in group}
    new_keys = [(h["day"], h["id"]) for h in ranking.unjudged(_recent_headlines())
                if (h["day"], h["id"]) in contender_keys]
    for key in new_keys:
        _update_existing(key, UpdateExpression="ADD ShadowFailedBatches :batch",
                         ExpressionAttributeValues={":batch": {batch_id}})
    print(f"Counted a failed update against {len(new_keys)} new headlines; "
          f"headlines in {ranking.MAX_FAILED_UPDATES} failed updates are given up on")


def _write_running_set(groups: list, running_set: list):
    """Mark every contender seen and give each its place in the running set
    (or take its place away), then strip places from headlines that aged out."""
    places = {key: place for place, key in enumerate(running_set, start=1)}
    contender_keys = {(ref["day"], ref["id"]) for group in groups for ref in group}
    seen_at = _utc_now().isoformat()
    for key in contender_keys:
        _record_judgment(key, places.get(key), seen_at)

    aged_out = [h for h in _recent_headlines()
                if h["shadow_rank"] is not None and (h["day"], h["id"]) not in contender_keys]
    for h in aged_out:
        _update_existing((h["day"], h["id"]), UpdateExpression="REMOVE ShadowRank")
    print(f"Wrote {len(contender_keys)} judgments, cleared {len(aged_out)} aged-out places")


def _write_new_places(running_set: list, order: list):
    """Rewrite ShadowRank where the final moved a headline."""
    merged_place = {key: place for place, key in enumerate(running_set, start=1)}
    moved = [(key, place) for place, key in enumerate(order, start=1)
             if merged_place[key] != place]
    for key, place in moved:
        _update_existing(key, UpdateExpression="SET ShadowRank = :place",
                         ExpressionAttributeValues={":place": place})
    print(f"Final moved {len(moved)} headlines")


def _record_judgment(key: tuple, place, seen_at: str):
    seen = "SET ShadowSeenAt = if_not_exists(ShadowSeenAt, :seen)"
    if place is None:
        _update_existing(key, UpdateExpression=f"{seen} REMOVE ShadowRank",
                         ExpressionAttributeValues={":seen": seen_at})
    else:
        _update_existing(key, UpdateExpression=f"{seen}, ShadowRank = :place",
                         ExpressionAttributeValues={":seen": seen_at, ":place": place})


def _record_version():
    _headlines_table.put_item(Item={
        **VERSION_KEY,
        "Version": ranking.ranker_version(PANEL, FINAL_JUDGES),
        "UpdatedAt": _utc_now().isoformat(),
    })


def _update_existing(key: tuple, **update):
    """Update a headline only if it still exists, because update_item
    creates a missing item."""
    day, headline_id = key
    try:
        _headlines_table.update_item(
            Key={"YearMonthDay": day, "HeadlineId": headline_id},
            ConditionExpression="attribute_exists(HeadlineId)",
            **update,
        )
    except _headlines_table.meta.client.exceptions.ConditionalCheckFailedException:
        print(f"[shadow-rank] Headline {key} vanished mid-run — not updated")


def _refs(headlines: list) -> list:
    return [{"day": h["day"], "id": h["id"]} for h in headlines]


def _refs_of(keys: list) -> list:
    return [{"day": day, "id": headline_id} for day, headline_id in keys]


def _keys(refs: list) -> list:
    return [(ref["day"], ref["id"]) for ref in refs]


def _with_text(group_refs: list) -> list:
    """Resolve each reference to its headline. A headline deleted mid-run
    gets a stub so pool labels stay aligned between submit and process."""
    by_key = {(h["day"], h["id"]): h for h in _recent_headlines()}

    def headline(ref):
        return by_key.get((ref["day"], ref["id"])) or \
            {"day": ref["day"], "id": ref["id"], "headline": "(deleted)"}

    return [[headline(ref) for ref in group] for group in group_refs]


def _recent_headlines() -> list:
    today = datetime.datetime.now(ZoneInfo("America/New_York")).date()
    days = [(today - datetime.timedelta(days=n)).strftime("%Y%m%d")
            for n in range(_PARTITIONS_READ)]
    return [ranking.headline_from_item(item) for day in days for item in _query_day(day)]


def _query_day(day: str) -> list:
    query = {
        "KeyConditionExpression": Key("YearMonthDay").eq(day),
        "ProjectionExpression": "#day, #id, #text, #story, #angle, #created, "
                                "#seen, #place, #failed, #deferred",
        "ExpressionAttributeNames": {
            "#day": "YearMonthDay", "#id": "HeadlineId", "#text": "Headline",
            "#story": "StoryId", "#angle": "Angle", "#created": "CreateTime",
            "#seen": "ShadowSeenAt", "#place": "ShadowRank",
            "#failed": "ShadowFailedBatches", "#deferred": "Deferred",
        },
    }
    response = _headlines_table.query(**query)
    items = response.get("Items", [])
    while "LastEvaluatedKey" in response:
        response = _headlines_table.query(ExclusiveStartKey=response["LastEvaluatedKey"], **query)
        items.extend(response.get("Items", []))
    return items


def _utc_now() -> datetime.datetime:
    """Naive UTC, the form CreateTime is written in."""
    return datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
