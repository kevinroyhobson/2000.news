#!/usr/bin/env python3
"""
List the headlines in the running for the twice-daily Instagram digest.

Takes the best of the last three days from both rankers, the tournament
(CrossDayRank) and the shadow ranker (ShadowRank), without the ones curation
graded meh or bad. Headlines come best first by whichever ranker liked them
more, each with its real headline and permalink.

Usage (from backend/ with venv active):
    python3 Scratch/digest_candidates.py
"""

from grade_shadow import fetch_tournament_days, is_running

RANK_FIELDS = ('CrossDayRank', 'ShadowRank')
RANKER_LOCKS = ('tournament_lock', 'shadow_rank_lock')
WORST_RANK = 64
REJECTED_GRADES = {'meh', 'bad'}


def best_rank(headline: dict) -> int:
    return min(int(headline[field]) for field in RANK_FIELDS if headline.get(field) is not None)


def is_ranked(headline: dict) -> bool:
    return any(headline.get(field) is not None for field in RANK_FIELDS)


def candidates(headlines: list) -> list:
    contenders = [h for h in headlines
                  if is_ranked(h) and best_rank(h) <= WORST_RANK and h.get('Grade') not in REJECTED_GRADES]
    return sorted(contenders, key=best_rank)


def describe(headline: dict) -> str:
    grade = f" [{headline['Grade']}]" if headline.get('Grade') else ''
    return (f"{headline['Headline']}{grade}\n"
            f"  real: {headline.get('OriginalHeadline', '')}\n"
            f"  https://www.2000.news/{headline['YearMonthDay']}/{headline['HeadlineId']}")


def main():
    for lock in RANKER_LOCKS:
        if is_running(lock):
            print(f"WARNING: {lock} is held, so its ranks are mid-update.\n")
    print('\n\n'.join(describe(h) for h in candidates(fetch_tournament_days())))


if __name__ == '__main__':
    main()
