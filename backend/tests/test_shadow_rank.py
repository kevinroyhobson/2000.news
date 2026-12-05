import datetime
import importlib.util
import json
import pathlib
import sys
import types
from unittest import mock

import pytest

BACKEND = pathlib.Path(__file__).resolve().parents[1]
NOW = datetime.datetime(2026, 12, 3, 12, 0)


def _load(name, relative_path, stubs=None):
    spec = importlib.util.spec_from_file_location(name, BACKEND / relative_path)
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, stubs or {}):
        spec.loader.exec_module(module)
    return module


def _stub_module(name, **attributes):
    module = types.ModuleType(name)
    module.__dict__.update(attributes)
    return module


llm_json = _load("llm_json_module", "lib/llm_json.py")
ranking = _load("shadow_ranking_module", "ShadowRank/ranking.py", {
    "lib": _stub_module("lib", llm_json=llm_json),
    "lib.llm_json": llm_json,
})


def _headline(id, story="s1", angle="pun", hours_old=1, seen=False, place=None,
              deferred=False, failed_updates=0, day="20261203"):
    created = (NOW - datetime.timedelta(hours=hours_old)).isoformat()
    return {"day": day, "id": id, "headline": f"Headline {id}", "story_id": story,
            "angle": angle, "create_time": created, "seen": seen,
            "shadow_rank": place, "failed_updates": failed_updates, "deferred": deferred}


# --- who is in contention -------------------------------------------------

def test_contenders_are_the_running_set_plus_unseen_headlines_in_the_window():
    kept = _headline("kept", seen=True, place=3)
    dropped = _headline("dropped", seen=True)
    new = _headline("new")
    aged_out = _headline("old", hours_old=73, seen=True, place=1)

    contenders = ranking.contenders([kept, dropped, new, aged_out], NOW)

    assert [h["id"] for h in contenders] == ["kept", "new"]


def test_a_backlog_is_capped_by_story_oldest_stories_first(monkeypatch):
    monkeypatch.setattr(ranking, "MAX_NEW_STORIES", 2)
    headlines = [_headline(f"{story}{n}", story=story, hours_old=age)
                 for story, age in [("newest", 1), ("oldest", 30), ("middle", 10)]
                 for n in range(2)]

    contenders = ranking.contenders(headlines, NOW)

    assert {h["story_id"] for h in contenders} == {"oldest", "middle"}
    assert len(contenders) == 4


def test_only_undeferred_unseen_headlines_in_the_window_await_judgment():
    headlines = [_headline("waiting"), _headline("deferred", deferred=True),
                 _headline("seen", seen=True), _headline("old", hours_old=80)]

    assert [h["id"] for h in ranking.awaiting_judgment(headlines, NOW)] == ["waiting"]


def test_headlines_in_too_many_failed_updates_are_given_up_on():
    retrying = _headline("retrying", story="s1", failed_updates=1)
    given_up = _headline("given_up", story="s2", failed_updates=2)

    assert [h["id"] for h in ranking.contenders([retrying, given_up], NOW)] == ["retrying"]
    assert [h["id"] for h in ranking.awaiting_judgment([retrying, given_up], NOW)] == ["retrying"]


def test_items_with_null_angle_or_story_still_group():
    items = [
        {"YearMonthDay": "20261203", "HeadlineId": "a", "Headline": "A",
         "StoryId": "s1", "Angle": None, "CreateTime": "2026-12-03T10:00:00"},
        {"YearMonthDay": "20261203", "HeadlineId": "b", "Headline": "B",
         "StoryId": "s1", "Angle": "pun", "CreateTime": "2026-12-03T10:00:00",
         "ShadowSeenAt": "x", "ShadowRank": 4, "ShadowFailedBatches": {"batch1"}},
        {"YearMonthDay": "20261203", "HeadlineId": "c", "Headline": "C",
         "StoryId": None, "CreateTime": "2026-12-03T10:00:00"},
    ]

    headlines = [ranking.headline_from_item(item) for item in items]

    assert (headlines[0]["angle"], headlines[2]["story_id"]) == ("", "")
    assert (headlines[1]["seen"], headlines[1]["shadow_rank"], headlines[1]["failed_updates"]) == \
        (True, 4, 1)
    assert len(ranking.group_by_angle(headlines)) == 3


def test_versions_of_one_angle_share_a_group():
    headlines = [_headline("a1", angle="pun"), _headline("b1", angle="format"),
                 _headline("a2", angle="pun"), _headline("c1", story="s2", angle="pun")]

    groups = ranking.group_by_angle(headlines)

    assert sorted([h["id"] for h in group] for group in groups) == \
        [["a1", "a2"], ["b1"], ["c1"]]


# --- what a judge sees ----------------------------------------------------

def test_a_seed_rebuilds_the_same_pool():
    groups = ranking.group_by_angle([_headline(f"h{n}", angle=f"angle{n // 2}")
                                     for n in range(10)])

    assert ranking.build_pool(groups, 7) == ranking.build_pool(groups, 7)
    assert ranking.build_pool(groups, 7).text != ranking.build_pool(groups, 8).text


def test_pool_labels_name_each_version_within_its_group():
    groups = [[_headline("a1"), _headline("a2")], [_headline("b1", angle="other")]]

    pool = ranking.build_pool(groups, 1)

    assert pool.headline_count == 3 and pool.group_count == 2
    by_key = {key: (label, group) for label, (group, key) in pool.labels.items()}
    a1_label, a1_group = by_key[("20261203", "a1")]
    a2_label, a2_group = by_key[("20261203", "a2")]
    assert a1_group == a2_group == 0
    assert a1_label[:-1] == a2_label[:-1]
    assert f"{a1_label}: Headline a1" in pool.text


def test_a_group_past_26_versions_keeps_every_version():
    pool = ranking.build_pool([[_headline(f"h{n}") for n in range(30)]], 1)

    assert pool.headline_count == 30
    assert {"g0a", "g0z", "g0aa", "g0ad"} <= set(pool.labels)


def test_a_small_pool_asks_for_no_more_picks_than_it_has_angles():
    pool = ranking.build_pool([[_headline(f"h{n}", angle=f"a{n}")] for n in range(10)], 1)

    assert (pool.keep_count, pool.top_count) == (10, 10)
    assert "Choose the 10 best headlines." in ranking.judge_prompt(pool)


def test_the_request_leaves_thinking_to_the_model_and_sets_effort():
    pool = ranking.build_pool([[_headline("h1")]], 1)

    request = ranking.judge_request("pass0", pool, system_prompt="criteria",
                                    model="claude-fable-5-2", effort="high")

    params = request["params"]
    assert request["custom_id"] == "pass0"
    assert "thinking" not in params
    assert params["output_config"] == {"effort": "high"}
    assert params["system"][0]["cache_control"] == {"type": "ephemeral"}


# --- reading a judge's reply ----------------------------------------------

def _two_angle_pool():
    groups = [[_headline("a1"), _headline("a2")], [_headline("b1", angle="other")]]
    pool = ranking.build_pool(groups, 1)
    label_of = {key[1]: label for label, (_, key) in pool.labels.items()}
    return pool, label_of


def test_parse_maps_labels_back_to_headlines_in_order():
    pool, label = _two_angle_pool()
    reply = json.dumps({"top": [label["b1"], label["a2"]], "rest": []})

    picks = ranking.parse_picks(reply, pool)

    assert [key[1] for _, key in picks.top] == ["b1", "a2"]


def test_parse_ignores_unknown_repeated_and_second_versions_of_an_angle():
    pool, label = _two_angle_pool()
    reply = json.dumps({"top": [label["a1"], "g99z", label["a1"], label["a2"]],
                        "rest": [label["b1"]]})

    picks = ranking.parse_picks(reply, pool)

    assert [key[1] for _, key in picks.top] == ["a1"]
    assert [key[1] for _, key in picks.rest] == ["b1"]


def test_a_reply_without_a_ranking_is_unusable():
    pool, _ = _two_angle_pool()

    with pytest.raises(ranking.UnusableRanking):
        ranking.parse_picks("I can't help with ranking these.", pool)
    with pytest.raises(ranking.UnusableRanking):
        ranking.parse_picks(json.dumps({"top": ["nope"], "rest": []}), pool)


# --- merging passes -------------------------------------------------------

def _entry(group, id):
    return (group, ("20261203", id))


def test_merge_keeps_every_headline_either_pass_picked_best_first():
    first = ranking.Picks(top=[_entry(0, "a"), _entry(1, "b")], rest=[_entry(2, "c")])
    second = ranking.Picks(top=[_entry(1, "b"), _entry(3, "d")], rest=[_entry(0, "a")])

    merged = ranking.merge([first, second])

    assert [key[1] for key in merged] == ["b", "a", "d", "c"]


def test_merge_keeps_the_better_version_when_passes_disagree_on_phrasing():
    first = ranking.Picks(top=[_entry(0, "a1"), _entry(1, "b")], rest=[])
    second = ranking.Picks(top=[_entry(1, "b"), _entry(0, "a2")], rest=[])

    merged = ranking.merge([first, second])

    assert [key[1] for key in merged] == ["b", "a1"]


# --- the stream trigger ---------------------------------------------------

def _load_trigger():
    lock = _stub_module("lib.pipeline_lock", SHADOW_RANK="shadow_rank_lock",
                        acquire=lambda name: None, release=lambda name, token: None)
    return _load("shadow_trigger_module", "ShadowRank/trigger.py", {
        "boto3": _stub_module("boto3", client=lambda *args, **kwargs: None),
        "lib": _stub_module("lib", pipeline_lock=lock),
        "lib.pipeline_lock": lock,
    })


def _record(deferred=None):
    image = {"HeadlineId": {"S": "abc"}}
    if deferred is not None:
        image["Deferred"] = {"BOOL": deferred}
    return {"eventName": "INSERT", "dynamodb": {"NewImage": image}}


def test_a_batch_of_only_deferred_headlines_starts_no_update():
    trigger = _load_trigger()

    assert trigger.shadow_rank({"Records": [_record(True), _record(True)]}, None) == "Deferred"


def test_one_scheduled_headline_starts_an_update(monkeypatch):
    trigger = _load_trigger()
    started = []
    monkeypatch.setattr(trigger.pipeline_lock, "acquire", lambda name: "token")
    monkeypatch.setattr(trigger, "_sfn", types.SimpleNamespace(
        start_execution=lambda **kwargs: started.append(kwargs) or {"executionArn": "arn"}))
    monkeypatch.setenv("SHADOW_RANK_STATE_MACHINE_ARN", "arn:shadow")

    result = trigger.shadow_rank({"Records": [_record(True), _record()]}, None)

    assert result == "Started shadow rank pipeline"
    assert json.loads(started[0]["input"]) == {"lock_token": "token"}


def test_an_update_already_running_starts_nothing():
    trigger = _load_trigger()

    assert trigger.shadow_rank({"Records": [_record()]}, None) == "Shadow ranker already running"


# --- failure alert --------------------------------------------------------

def _load_alert(sent):
    telegram = _stub_module("lib.telegram",
                            send_message=lambda chat_id, text: sent.append((chat_id, text)))
    return _load("shadow_alert_module", "ShadowRank/alert.py", {
        "lib": _stub_module("lib", telegram=telegram),
        "lib.telegram": telegram,
    })


def test_a_refusal_posts_its_category_to_the_channel(monkeypatch):
    sent = []
    alert = _load_alert(sent)
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "@channel")
    cause = json.dumps({"errorType": "UnusableRanking", "errorMessage": "refusal (cyber)"})

    alert.post_failure({"Error": "UnusableRanking", "Cause": cause})

    assert sent == [("@channel", "Shadow ranker failed: refusal (cyber)")]


def test_an_unanswered_pass_posts_why():
    alert = _load_alert([])
    cause = json.dumps({"errorType": "UnansweredPass", "errorMessage": "batch result canceled"})

    message = alert.failure_message({"Error": "UnansweredPass", "Cause": cause})

    assert message == "Shadow ranker failed: batch result canceled"


def test_any_other_failure_is_named_by_its_error_type():
    alert = _load_alert([])

    message = alert.failure_message({"Error": "Sandbox.Timedout", "Cause": "Task timed out"})

    assert message == "Shadow ranker failed: Sandbox.Timedout"


# --- the panel and the final ----------------------------------------------

def test_a_headline_only_one_of_three_judges_keeps_stays_in_the_running_set():
    fable = ranking.Picks(top=[_entry(0, "a"), _entry(1, "b")], rest=[])
    other_fable = ranking.Picks(top=[_entry(1, "b"), _entry(0, "a")], rest=[])
    opus = ranking.Picks(top=[_entry(2, "alfred")], rest=[])

    merged = ranking.merge([fable, other_fable, opus])

    assert [key[1] for key in merged] == ["a", "b", "alfred"]


def test_finalists_are_what_any_judge_ranked_in_its_top_in_running_set_order():
    fable = ranking.Picks(top=[_entry(0, "a")], rest=[_entry(1, "kept")])
    opus = ranking.Picks(top=[_entry(2, "alfred")], rest=[_entry(0, "a")])
    running_set = [("20261203", id) for id in ["a", "kept", "alfred"]]

    finalists = ranking.finalists([fable, opus], running_set)

    assert [key[1] for key in finalists] == ["a", "alfred"]


def test_a_seed_rebuilds_the_same_final_pool():
    headlines = [_headline(f"h{n}") for n in range(12)]

    assert ranking.build_final_pool(headlines, 3) == ranking.build_final_pool(headlines, 3)
    assert ranking.build_final_pool(headlines, 3).text != ranking.build_final_pool(headlines, 4).text


def test_the_final_asks_for_the_top_ten_or_every_finalist_if_fewer():
    many = ranking.build_final_pool([_headline(f"h{n}") for n in range(40)], 1)
    few = ranking.build_final_pool([_headline(f"h{n}") for n in range(6)], 1)

    assert "Choose the 10 best and rank them" in ranking.final_prompt(many)
    assert "Choose the 6 best and rank them" in ranking.final_prompt(few)


def test_parse_final_maps_labels_and_drops_unknown_repeated_and_extra_ids(monkeypatch):
    monkeypatch.setattr(ranking, "FINAL_COUNT", 2)
    pool = ranking.build_final_pool([_headline(id) for id in ["a", "b", "c"]], 1)
    label = {key[1]: name for name, key in pool.labels.items()}
    reply = json.dumps({"top": [label["b"], "f99", label["b"], label["a"], label["c"]]})

    assert [key[1] for key in ranking.parse_final(reply, pool)] == ["b", "a"]
    with pytest.raises(ranking.UnusableRanking):
        ranking.parse_final("Sorry, no.", pool)


def test_the_finals_leaders_head_the_front_page_and_the_rest_keep_merged_order(monkeypatch):
    monkeypatch.setattr(ranking, "FINAL_COUNT", 2)
    running_set = [("20261203", id) for id in ["a", "b", "c", "d", "e"]]
    fable = [("20261203", "d"), ("20261203", "b")]
    opus = [("20261203", "d"), ("20261203", "e")]

    order = ranking.front_page_order([fable, opus], running_set)

    assert [key[1] for key in order] == ["d", "b", "a", "c", "e"]


def test_the_version_names_each_judge():
    version = ranking.ranker_version(["claude-fable-5-2", "claude-fable-5-2", "claude-opus-5-5"],
                                     ["claude-fable-5-2", "claude-opus-5-5"])

    assert version == "panel fable-5-2 x2, opus-5-5; final fable-5-2, opus-5-5"


# --- the pipeline going on without a judge --------------------------------

class _ConditionFailed(Exception):
    pass


def _load_pipeline():
    table = types.SimpleNamespace(
        get_item=lambda **kwargs: {}, put_item=lambda **kwargs: None,
        update_item=lambda **kwargs: None, query=lambda **kwargs: {"Items": []},
        meta=types.SimpleNamespace(client=types.SimpleNamespace(
            exceptions=types.SimpleNamespace(ConditionalCheckFailedException=_ConditionFailed))))
    boto3 = _stub_module("boto3", resource=lambda *args: types.SimpleNamespace(Table=lambda name: table),
                         client=lambda *args: None)
    conditions = _stub_module("boto3.dynamodb.conditions", Key=lambda name: None)
    langfuse = _stub_module("langfuse", observe=lambda **kwargs: (lambda fn: fn),
                            get_client=lambda: types.SimpleNamespace(
                                flush=lambda: None, update_current_generation=lambda **kwargs: None))
    lib = {
        "pipeline_lock": _stub_module("lib.pipeline_lock"),
        "anthropic_batches": _stub_module("lib.anthropic_batches", check_batch_state=None,
                                          resolve_batch=None, submit_batch=None),
        "judging": _stub_module("lib.judging", JUDGING_CRITERIA="criteria",
                                load_exemplars_appendix=lambda table: ""),
        "ssm_secrets": _stub_module("lib.ssm_secrets", get_secret=lambda name: "secret"),
    }
    shadow = {"alert": _stub_module("ShadowRank.alert"), "ranking": ranking}
    return _load("shadow_pipeline_module", "ShadowRank/pipeline.py", {
        "anthropic": _stub_module("anthropic"),
        "boto3": boto3,
        "boto3.dynamodb": _stub_module("boto3.dynamodb"),
        "boto3.dynamodb.conditions": conditions,
        "langfuse": langfuse,
        "lib": _stub_module("lib", **lib),
        **{f"lib.{name}": module for name, module in lib.items()},
        "ShadowRank": _stub_module("ShadowRank", **shadow),
        **{f"ShadowRank.{name}": module for name, module in shadow.items()},
    })


def _answer(text):
    return {"text": text, "usage": {}, "via": "batch"}


def _refusal():
    return {"error": "refusal (general_harms)", "answered": True}


def _panel_state(pipeline, monkeypatch, headlines):
    monkeypatch.setattr(pipeline, "_recent_headlines", lambda: headlines)
    monkeypatch.setattr(pipeline, "_utc_now", lambda: NOW)
    monkeypatch.setattr(pipeline, "get_anthropic_client", lambda: None)
    groups = ranking.group_by_angle(headlines)
    return {"groups": [[{"day": h["day"], "id": h["id"]} for h in group] for group in groups],
            "passes": [{"model": "claude-fable-5-2", "seed": 1},
                       {"model": "claude-fable-5-2", "seed": 2},
                       {"model": "claude-opus-5-5", "seed": 3}],
            "batch": {"batch_id": "batch1"}}


def _pick(pool, *ids):
    label = {key[1]: name for name, (_, key) in pool.labels.items()}
    return json.dumps({"top": [label[id] for id in ids], "rest": []})


def test_the_panel_goes_on_with_the_judges_that_answered(monkeypatch):
    pipeline = _load_pipeline()
    headlines = [_headline(id, angle=id) for id in ["a", "b", "c"]]
    state = _panel_state(pipeline, monkeypatch, headlines)
    pools = [pool for _, pool in pipeline._panel(state)]
    replies = {"pass0": _answer(_pick(pools[0], "a", "b")),
               "pass1": _answer(_pick(pools[1], "b", "a")),
               "pass2": _refusal()}
    written, struck = [], []
    monkeypatch.setattr(pipeline, "resolve_batch", lambda *args, **kwargs: replies)
    monkeypatch.setattr(pipeline, "_write_running_set", lambda groups, running_set: written.append(running_set))
    monkeypatch.setattr(pipeline, "_record_version", lambda: None)
    monkeypatch.setattr(pipeline, "_record_failed_update", lambda *args: struck.append(args))

    result = pipeline.process(state)

    assert [key[1] for key in written[0]] == ["a", "b"]
    assert [ref["id"] for ref in result["finalists"]] == ["a", "b"]
    assert result["final_count"] == 2 and len(result["final_judges"]) == 2
    assert struck == []


def test_a_panel_without_one_usable_answer_fails_and_strikes_the_new_headlines(monkeypatch):
    pipeline = _load_pipeline()
    state = _panel_state(pipeline, monkeypatch, [_headline("a")])
    struck = []
    monkeypatch.setattr(pipeline, "resolve_batch",
                        lambda *args, **kwargs: {f"pass{n}": _refusal() for n in range(3)})
    monkeypatch.setattr(pipeline, "_record_failed_update", lambda *args: struck.append(args))

    with pytest.raises(ranking.UnusableRanking, match="refusal"):
        pipeline.process(state)
    assert struck == [(state["groups"], "batch1")]


def test_the_final_reorders_the_front_page_with_the_judges_that_answered(monkeypatch):
    pipeline = _load_pipeline()
    headlines = [_headline(id, angle=id) for id in ["a", "b", "c"]]
    _panel_state(pipeline, monkeypatch, headlines)
    refs = [{"day": h["day"], "id": h["id"]} for h in headlines]
    state = {"running_set": refs, "finalists": refs[1:], "batch": {"batch_id": "final"},
             "final_judges": [{"model": "claude-fable-5-2", "seed": 1},
                              {"model": "claude-opus-5-5", "seed": 2}]}
    [(_, pool), _] = pipeline._final(state)
    label = {key[1]: name for name, key in pool.labels.items()}
    replies = {"final0": _answer(json.dumps({"top": [label["c"], label["b"]]})),
               "final1": {"error": "batch result expired", "answered": False}}
    moved = []
    monkeypatch.setattr(pipeline, "resolve_batch", lambda *args, **kwargs: replies)
    monkeypatch.setattr(pipeline, "_update_existing",
                        lambda key, **update: moved.append((key[1], update["ExpressionAttributeValues"][":place"])))

    pipeline.process_final(state)

    assert moved == [("c", 1), ("a", 3)]
