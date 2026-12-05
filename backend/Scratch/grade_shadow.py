#!/usr/bin/env python3
"""
Blind A/B grading of the shadow ranker against the tournament.

Takes each judge's top 24 from the same headlines: the days /today ranks
from, limited to headlines both the tournament and the shadow have judged.
Grading waits while either ranker is mid-run: the tournament's ranks are
stale until its cross-day pass finishes, and the shadow's top places are
stale until its final round does. The shadow's order is ShadowRank, the
tournament's is CrossDayRank (the judge's own order, before
curation grades reorder /today). Headlines both picked are set aside, and
the rest pair up in order: the shadow's best pick the tournament left out
against the tournament's best pick the shadow left out, and so on down. You
pick the funnier of each pair without knowing which side is which, and the
tally says whose taste matches yours.

Picks append to grades_shadow.jsonl, tagged with the shadow ranker version
behind the lists (the META item shadow_rank_version, which names its judges).
The tally counts the current version's grades, with earlier versions listed
under it, so a change to the ranker starts a fresh read. Within a version
each headline is graded once, so the tally counts distinct headlines; re-run
any time to grade new disagreements as the lists move.

After grading it prints both lists, marking shared picks and your curation
grades.

Usage (from backend/ with venv active):
    python3 Scratch/grade_shadow.py            # grade, then show the lists
    python3 Scratch/grade_shadow.py --lists    # just the lists
    python3 Scratch/grade_shadow.py --tally    # just the running tally
"""

import argparse
import datetime
import json
import math
import os
import random
import time
from zoneinfo import ZoneInfo

import boto3
from boto3.dynamodb.conditions import Key

FRONT_PAGE = 24
# /today ranks from today and the two days before (NY).
TOURNAMENT_DAYS = 3
# Longer than a headline normally waits for its update: a deferred headline
# waits for the next scheduled fetch, up to nine hours overnight.
UNJUDGED_WARNING_HOURS = 12
# Grades from before the ranker recorded its version, when it was two Fable
# passes and no final round.
FIRST_VERSION = 'panel fable-5-2 x2; no final'
GRADES_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'grades_shadow.jsonl')

BOLD = '\033[1m'
DIM = '\033[2m'
RESET = '\033[0m'


def headlines_table():
    return boto3.resource('dynamodb', region_name='us-east-2').Table('SubvertedHeadlines')


def is_running(lock_name: str) -> bool:
    lock = headlines_table().get_item(
        Key={'YearMonthDay': 'META', 'HeadlineId': lock_name}).get('Item')
    return lock is not None and int(lock['ExpiresAt']) >= time.time()


def shadow_version() -> str:
    item = headlines_table().get_item(
        Key={'YearMonthDay': 'META', 'HeadlineId': 'shadow_rank_version'}).get('Item')
    return item['Version'] if item else FIRST_VERSION


def version_of(record: dict) -> str:
    return record.get('shadow_version', FIRST_VERSION)


def fetch_tournament_days() -> list:
    table = headlines_table()
    today = datetime.datetime.now(ZoneInfo('America/New_York'))
    headlines = []
    for offset in range(TOURNAMENT_DAYS):
        day = (today - datetime.timedelta(days=offset)).strftime('%Y%m%d')
        query = {'KeyConditionExpression': Key('YearMonthDay').eq(day)}
        response = table.query(**query)
        headlines.extend(response.get('Items', []))
        while 'LastEvaluatedKey' in response:
            response = table.query(ExclusiveStartKey=response['LastEvaluatedKey'], **query)
            headlines.extend(response.get('Items', []))
    return headlines


def comparable(headlines: list) -> list:
    """Headlines both judges could have picked: the tournament ranks these
    days, and both judges have seen these headlines."""
    return [h for h in headlines if 'ShadowSeenAt' in h and 'TournamentBatch' in h]


def front_page(headlines: list, rank_field: str) -> list:
    ranked = [h for h in headlines if h.get(rank_field) is not None]
    return sorted(ranked, key=lambda h: int(h[rank_field]))[:FRONT_PAGE]


def key(h: dict) -> tuple:
    return (h['YearMonthDay'], h['HeadlineId'])


def disagreement_pairs(shadow: list, live: list, graded: set) -> list:
    """(shadow pick, live pick) pairs of the lists' exclusive picks that
    haven't been graded yet: each side's best, then each side's next, and so
    on. Each record keeps both headlines' own ranks."""
    shadow_keys = {key(h) for h in shadow}
    live_keys = {key(h) for h in live}
    shadow_only = [h for h in shadow if key(h) not in live_keys | graded]
    live_only = [h for h in live if key(h) not in shadow_keys | graded]
    return list(zip(shadow_only, live_only))


def load_records() -> list:
    if not os.path.exists(GRADES_PATH):
        return []
    with open(GRADES_PATH) as f:
        return [json.loads(line) for line in f if line.strip()]


def graded_headlines(records: list, version: str) -> set:
    return {(r[side]['year_month_day'], r[side]['headline_id'])
            for r in records if version_of(r) == version for side in ('shadow', 'live')}


def to_record(h: dict, rank_field: str) -> dict:
    return {
        'headline_id': h['HeadlineId'],
        'year_month_day': h['YearMonthDay'],
        'headline': h.get('Headline', ''),
        'rank': int(h[rank_field]),
        'grade': h.get('Grade'),
    }


def grade(pairs: list, version: str) -> int:
    if not pairs:
        print("No new disagreements to grade.")
        return 0

    print(f"{len(pairs)} new pairs. [a] left funnier   [b] right funnier   [s] skip   [q] quit")
    print("(the side each headline comes from is hidden and shuffled per pair)")
    random.shuffle(pairs)
    graded = 0
    with open(GRADES_PATH, 'a') as f:
        for i, (shadow, live) in enumerate(pairs):
            sides = [('shadow', shadow), ('live', live)]
            random.shuffle(sides)
            print(f"\n{BOLD}── pair {i + 1}/{len(pairs)} ──{RESET}\n")
            print(f"{BOLD}A:{RESET} {sides[0][1].get('Headline', '')}\n")
            print(f"{BOLD}B:{RESET} {sides[1][1].get('Headline', '')}\n")
            choice = _ask()
            if choice == 'q':
                break
            if choice == 's':
                continue
            record = {
                'timestamp': datetime.datetime.now().isoformat(),
                'shadow': to_record(shadow, 'ShadowRank'),
                'live': to_record(live, 'CrossDayRank'),
                'pick': sides[0][0] if choice == 'a' else sides[1][0],
                'shadow_version': version,
            }
            f.write(json.dumps(record) + '\n')
            f.flush()
            graded += 1
    print(f"\nGraded {graded} pairs this session.")
    return graded


def _ask() -> str:
    while True:
        try:
            choice = input("? ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            return 'q'
        if choice in ('a', 'b', 's', 'q'):
            return choice
        print("(a/b/s/q only)")


def print_tally(version: str):
    by_version = {}
    for r in load_records():
        by_version.setdefault(version_of(r), []).append(r)
    current = by_version.pop(version, [])
    print(f"\n{DIM}Shadow ranker: {version}{RESET}")
    if current:
        print(f"{BOLD}{_tally_line(current)}{RESET}")
        if len(current) < 40:
            print(f"{DIM}{len(current)} pairs is thin; about 40 gives a usable read.{RESET}")
    else:
        print("No graded pairs for this version yet.")
    for earlier, records in by_version.items():
        print(f"{DIM}Earlier, {earlier}: {_tally_line(records)}{RESET}")


def _tally_line(records: list) -> str:
    n = len(records)
    wins = sum(r['pick'] == 'shadow' for r in records)
    p = wins / n
    z = (p - 0.5) / math.sqrt(0.25 / n)
    p_value = 2 * (1 - 0.5 * (1 + math.erf(abs(z) / math.sqrt(2))))
    low, high = _wilson_interval(wins, n)
    verdict = 'SIGNIFICANT' if p_value < 0.05 else 'n.s.'
    return (f"Shadow won {wins}/{n} = {p * 100:.0f}% "
            f"(95% CI {low * 100:.0f}-{high * 100:.0f}%), vs 50/50 p={p_value:.3g} {verdict}")


def _wilson_interval(wins: int, n: int, z: float = 1.96) -> tuple:
    """A 95% interval that stays honest at small n, where the plain normal
    interval collapses to 0-0% or 100-100%."""
    p = wins / n
    center = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return center - half, center + half


def print_lists(shadow: list, live: list):
    shadow_keys = {key(h) for h in shadow}
    live_keys = {key(h) for h in live}
    print(f"\nBoth picked {len(shadow_keys & live_keys)} of the top {FRONT_PAGE}. "
          f"{DIM}= on both lists{RESET}")
    for title, page, rank_field, other_keys in [
        ('SHADOW', shadow, 'ShadowRank', live_keys),
        ('TOURNAMENT', live, 'CrossDayRank', shadow_keys),
    ]:
        print(f"\n{BOLD}{title}{RESET}  {_grade_summary(page)}")
        for h in page:
            shared = '=' if key(h) in other_keys else ' '
            graded = f" {DIM}[{h['Grade']}]{RESET}" if h.get('Grade') else ''
            print(f"{int(h[rank_field]):>3} {shared} {h.get('Headline', '')}{graded}")


def _grade_summary(page: list) -> str:
    counts = {}
    for h in page:
        if h.get('Grade'):
            counts[h['Grade']] = counts.get(h['Grade'], 0) + 1
    return ', '.join(f"{n} {g}" for g, n in counts.items()) or 'no curation grades'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--lists', action='store_true', help='show both front pages, no grading')
    ap.add_argument('--tally', action='store_true', help='show the running tally, no grading')
    args = ap.parse_args()

    version = shadow_version()
    if args.tally:
        print_tally(version)
        return

    # Checked before the read, because a run that starts after this check
    # can't write its ranks until its batches come back.
    for lock_name, ranker in [('tournament_lock', 'The tournament'),
                              ('shadow_rank_lock', 'The shadow ranker')]:
        if not args.lists and is_running(lock_name):
            print(f"{BOLD}{ranker} is mid-run{RESET}, so its ranks are stale until it finishes. "
                  "Grade once it's done; --lists shows where things stand now.")
            return

    headlines = fetch_tournament_days()
    warn_about_unjudged_headlines(headlines)
    shadow_judged = comparable(headlines)
    shadow = front_page(shadow_judged, 'ShadowRank')
    live = front_page(shadow_judged, 'CrossDayRank')
    if not shadow:
        print("The shadow ranker hasn't ranked anything from these days yet.")
        return

    if args.lists:
        print_lists(shadow, live)
        return
    grade(disagreement_pairs(shadow, live, graded_headlines(load_records(), version)), version)
    print_tally(version)
    print_lists(shadow, live)


def warn_about_unjudged_headlines(headlines: list):
    """Headlines the shadow should have judged by now are missing from both
    lists: ones in a failed update, and ones older than any normal wait, which
    is how a batch that never answers shows up."""
    overdue = (datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
               - datetime.timedelta(hours=UNJUDGED_WARNING_HOURS)).isoformat()
    unjudged = [h for h in headlines if 'ShadowSeenAt' not in h
                and (h.get('ShadowFailedBatches') or h.get('CreateTime', '') < overdue)]
    if unjudged:
        print(f"{BOLD}{len(unjudged)} headlines from these days are still unjudged by the shadow "
              f"ranker.{RESET} See the ShadowRankPipeline executions in Step Functions.\n")


if __name__ == '__main__':
    main()
