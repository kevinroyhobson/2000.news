# ShadowRank

An experiment running beside the tournament: a different way to pick the best headlines, scored blind against the tournament's picks before it touches the site. Nothing on the site reads what it writes.

## How it ranks

The shadow ranker keeps a running set of the best headlines written in the last 72 hours. When new headlines land, Fable 5.2 reads the running set plus the new headlines and picks the best 64, ranking the top 24 in order:

- Headlines are grouped by joke angle, and the judge keeps at most one phrasing per angle, plus one headline per joke across angles.
- The judge sees headlines only, never the source stories, so each has to stand on its own.
- Two passes read the same headlines in different shuffled orders. Every headline either pass keeps stays in the running set (usually 70-85 of them), ordered by its combined position across both passes. Where the passes kept different phrasings of one angle, the better-placed one stays.
- Headlines more than 72 hours old leave the set.

Both passes go out as one Anthropic message batch (half price). An update takes up to 25 stories; a backlog drains over back-to-back updates.

## What it writes

On `SubvertedHeadlines` items:

- `ShadowSeenAt`: when the ranker first judged the headline.
- `ShadowRank`: the headline's place in the running set, 1 best. Places 1-24 are the shadow front page. The attribute is removed once a headline drops out or ages out.

## Flow

```
SubvertedHeadlines INSERT stream -> ShadowRank/trigger.py (takes the shadow_rank_lock META item)
  -> ShadowRankPipeline state machine -> ShadowRank/pipeline.py:
       load -> submit -> poll -> process -> finalize
```

`finalize` releases the lock and starts another update if unseen headlines remain. Headlines written on demand (`Deferred`) wait for the next update a scheduled fetch starts, same as the tournament.

A pass whose reply holds no usable ranking (a refusal, unparseable output) fails the run without a retry. There are deliberately no model fallbacks: a fallback would swap in a different judge and muddy the comparison. The headlines stay unseen, so the next update picks them up.

## Grading it

`Scratch/grade_shadow.py` shows the shadow top 24 and the tournament's current top 24 over the same window, then walks through blind A/B pairs where the two disagree (`bin/news shadow`).

## Settings

On `ShadowRankPipelineFunction` in `template.yaml`: `SHADOW_RANK_MODEL` (default `claude-fable-5-2`), `SHADOW_RANK_EFFORT` (`high`) and `SHADOW_RANK_PASSES` (`2`). The window, keep and top counts and the story cap live in `ranking.py`.
