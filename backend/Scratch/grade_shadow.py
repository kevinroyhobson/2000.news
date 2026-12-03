#!/usr/bin/env python3
"""
Blind A/B grading of the shadow ranker against the tournament.

Takes each judge's front page, the shadow's (ShadowRank 1-24) and the
tournament's (CrossDayRank 1-24, the judge's own order before curation grades
reorder /today), and sets aside the headlines both picked. The rest pair up
by place: the shadow's best pick the tournament left out against the
tournament's best pick the shadow left out, and so on down. You pick the
funnier of each pair without knowing which side is which, and the tally says
whose taste matches yours. Picks append to grades_shadow.jsonl; re-run any
time to grade new disagreements as the lists move.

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
from zoneinfo import ZoneInfo

import boto3
from boto3.dynamodb.conditions import Key

FRONT_PAGE = 24
WINDOW_HOURS = 72
GRADES_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'grades_shadow.jsonl')

BOLD = '\033[1m'
DIM = '\033[2m'
RESET = '\033[0m'


def fetch_days(day_count: int) -> dict:
    """Headlines by NY day partition, newest day first."""
    table = boto3.resource('dynamodb', region_name='us-east-2').Table('SubvertedHeadlines')
    today = datetime.datetime.now(ZoneInfo('America/New_York'))
    days = {}
    for offset in range(day_count):
        day = (today - datetime.timedelta(days=offset)).strftime('%Y%m%d')
        query = {'KeyConditionExpression': Key('YearMonthDay').eq(day)}
        response = table.query(**query)
        items = response.get('Items', [])
        while 'LastEvaluatedKey' in response:
            response = table.query(ExclusiveStartKey=response['LastEvaluatedKey'], **query)
            items.extend(response.get('Items', []))
        days[day] = items
    return days


def front_page(headlines: list, rank_field: str) -> list:
    ranked = [h for h in headlines
              if h.get(rank_field) is not None and int(h[rank_field]) <= FRONT_PAGE]
    return sorted(ranked, key=lambda h: int(h[rank_field]))


def shadow_front_page(days: dict) -> list:
    """The shadow's places are rewritten every update; the window filter only
    hides places on headlines that aged out since the last one."""
    window_start = (datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
                    - datetime.timedelta(hours=WINDOW_HOURS)).isoformat()
    recent = [h for items in days.values() for h in items
              if h.get('CreateTime', '') >= window_start]
    return front_page(recent, 'ShadowRank')


def live_front_page(days: dict) -> list:
    """/today ranks from today and the two days before."""
    newest_three = list(days.values())[:3]
    return front_page([h for items in newest_three for h in items], 'CrossDayRank')


def key(h: dict) -> tuple:
    return (h['YearMonthDay'], h['HeadlineId'])


def disagreement_pairs(shadow: list, live: list) -> list:
    """(place, shadow pick, live pick) for each place where the lists'
    exclusive picks meet."""
    shadow_keys = {key(h) for h in shadow}
    live_keys = {key(h) for h in live}
    shadow_only = [h for h in shadow if key(h) not in live_keys]
    live_only = [h for h in live if key(h) not in shadow_keys]
    return [(place, s, l) for place, (s, l) in enumerate(zip(shadow_only, live_only), start=1)]


def load_records() -> list:
    if not os.path.exists(GRADES_PATH):
        return []
    with open(GRADES_PATH) as f:
        return [json.loads(line) for line in f if line.strip()]


def pair_id(shadow: dict, live: dict) -> frozenset:
    return frozenset({shadow['headline_id'], live['headline_id']})


def to_record(h: dict, rank_field: str) -> dict:
    return {
        'headline_id': h['HeadlineId'],
        'year_month_day': h['YearMonthDay'],
        'headline': h.get('Headline', ''),
        'rank': int(h[rank_field]),
        'grade': h.get('Grade'),
    }


def grade(pairs: list) -> int:
    graded_pairs = {pair_id(r['shadow'], r['live']) for r in load_records()}
    pairs = [(place, s, l) for place, s, l in pairs
             if pair_id(to_record(s, 'ShadowRank'), to_record(l, 'CrossDayRank')) not in graded_pairs]
    if not pairs:
        print("No new disagreements to grade.")
        return 0

    print(f"{len(pairs)} new pairs. [a] left funnier   [b] right funnier   [s] skip   [q] quit")
    print("(the side each headline comes from is hidden and shuffled per pair)")
    random.shuffle(pairs)
    graded = 0
    with open(GRADES_PATH, 'a') as f:
        for i, (place, shadow, live) in enumerate(pairs):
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
                'place': place,
                'shadow': to_record(shadow, 'ShadowRank'),
                'live': to_record(live, 'CrossDayRank'),
                'pick': sides[0][0] if choice == 'a' else sides[1][0],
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


def print_tally():
    records = load_records()
    if not records:
        print("No graded pairs yet.")
        return
    n = len(records)
    wins = sum(r['pick'] == 'shadow' for r in records)
    p = wins / n
    z = (p - 0.5) / math.sqrt(0.25 / n)
    p_value = 2 * (1 - 0.5 * (1 + math.erf(abs(z) / math.sqrt(2))))
    low, high = _wilson_interval(wins, n)
    verdict = 'SIGNIFICANT' if p_value < 0.05 else 'n.s.'
    print(f"\n{BOLD}Shadow won {wins}/{n} = {p * 100:.0f}%{RESET} "
          f"(95% CI {low * 100:.0f}-{high * 100:.0f}%), vs 50/50 p={p_value:.3g} {verdict}")
    if n < 40:
        print(f"{DIM}{n} pairs is thin; about 40 gives a usable read.{RESET}")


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

    if args.tally:
        print_tally()
        return

    days = fetch_days(WINDOW_HOURS // 24 + 1)
    shadow = shadow_front_page(days)
    live = live_front_page(days)
    if not shadow:
        print("The shadow ranker hasn't ranked anything in the window yet.")
        return

    if not args.lists:
        grade(disagreement_pairs(shadow, live))
        print_tally()
    print_lists(shadow, live)


if __name__ == '__main__':
    main()
