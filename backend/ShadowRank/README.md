# ShadowRank

An experiment running beside the tournament: a different way to pick the best headlines, scored blind against the tournament's picks before it touches the site. Nothing on the site reads what it writes.

## How it ranks

The shadow ranker keeps a running set of the best headlines written in the last 72 hours. When new headlines land, Fable 5.2 reads the running set plus the new headlines and picks the best 64, ranking the top 24 in order:

- Headlines are grouped by joke angle, and the judge keeps at most one phrasing per angle, plus one headline per joke across angles.
- The judge sees headlines only, never the source stories, so each has to stand on its own.
- Two passes read the same headlines in different shuffled orders. Every headline either pass keeps stays in the running set (usually 70-85 of them), ordered by its combined position across both passes. Where the passes kept different phrasings of one angle, the better-placed one stays.
- Headlines more than 72 hours old leave the set.

Both passes go out as one Anthropic message batch (half price), with no full-price fallback. An update takes up to 25 stories; a backlog drains over back-to-back updates.

## What it writes

On `SubvertedHeadlines` items:

- `ShadowSeenAt`: when the ranker first judged the headline.
- `ShadowRank`: the headline's place in the running set, 1 best. Places 1-24 are the shadow front page. Each update removes it from headlines that dropped out of the set, and from ones that aged out on any day up to one past the window. A headline whose day is older than that by the next successful update keeps a stale place, so read places from the last three days only, as `news shadow` does.
- `ShadowFailedUpdates`: how many updates failed while the headline was new.

## Flow

```
SubvertedHeadlines INSERT stream -> ShadowRank/trigger.py (takes the shadow_rank_lock META item)
  -> ShadowRankPipeline state machine -> ShadowRank/pipeline.py:
       load -> submit -> poll -> process -> finalize
```

`finalize` releases the lock and starts another update if unjudged headlines remain. Headlines written on demand (`Deferred`) wait for the next update a scheduled fetch starts, same as the tournament.

A pass without a usable ranking (a refusal, a reply that ran out of tokens, unparseable output, a request the batch didn't finish) fails the run without a retry, and nothing is re-bought at full price. There are deliberately no model fallbacks either: a fallback would swap in a different judge and muddy the comparison. The update's new headlines get another try in the next update; after two failed updates the ranker gives up on them, so a pool the judge won't rank can't hold back every update after it. A failed update posts why to the Telegram channel (for example `Shadow ranker failed: refusal (cyber)`), and failures show at the top of `news shadow` too.

## Grading it

`Scratch/grade_shadow.py` (`bin/news shadow`) takes each judge's top 24 from the same headlines, the days `/today` ranks from that the shadow has judged, and walks through blind A/B pairs where the two disagree. Each headline is graded once, so the tally counts distinct headlines.

## Settings

On `ShadowRankPipelineFunction` in `template.yaml`: `SHADOW_RANK_MODEL` (default `claude-fable-5-2`), `SHADOW_RANK_EFFORT` (`high`) and `SHADOW_RANK_PASSES` (`2`). The window, keep and top counts and the story cap live in `ranking.py`.
