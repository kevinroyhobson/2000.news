# ShadowRank

An experiment running beside the tournament: a different way to pick the best headlines, scored blind against the tournament's picks before it touches the site. Nothing on the site reads what it writes.

## How it ranks

The shadow ranker keeps a running set of the best headlines written in the last 72 hours. When new headlines land, a panel of judges reads the running set plus the new headlines, and each judge picks the best 64, ranking its top 24 in order:

- The panel is two Fable 5.2 judges and one Opus 5.5 judge. Opus rates elaborate reframes and long setups higher than Fable does, so the panel holds two tastes rather than one.
- Headlines are grouped by joke angle, and a judge keeps at most one phrasing per angle, plus one headline per joke across angles.
- Judges see headlines only, never the source stories, so each has to stand on its own.
- Each judge reads the headlines in its own shuffled order. Every headline any judge keeps stays in the running set, ordered by its combined position across the judges. A headline only one judge keeps survives, low in that order. Where judges kept different phrasings of one angle, the better-placed one stays.
- Headlines more than 72 hours old leave the set.

A final round then orders the front page. Every headline any panel judge ranked in its top 24 is a finalist (usually 40-50), which is how a headline only one judge loves gets a hearing. One Fable judge and one Opus judge each rank the 10 best finalists, and those 10 lead the running set by Borda count. Places 11 and down keep the panel's merged order.

Each round goes out as one Anthropic message batch (half price), with no full-price fallback and no fallback model. A round goes on with the judges that gave a usable answer and logs the ones that didn't. An update takes up to 25 stories; a backlog drains over back-to-back updates.

## What it writes

On `SubvertedHeadlines` items:

- `ShadowSeenAt`: when the ranker first judged the headline.
- `ShadowRank`: the headline's place in the running set, 1 best. Places 1-24 are the shadow front page. Each update removes it from headlines that dropped out of the set, and from ones that aged out on any day up to one past the window. A headline whose day is older than that by the next successful update keeps a stale place, so read places from the last three days only, as `news shadow` does.
- `ShadowFailedBatches`: the batch of each failed update the headline was new in, counting only updates where no panel judge gave a usable answer and at least one answered unusably. A set keyed by batch, so a retried run counts its update once.

It also keeps the META item `shadow_rank_version`, which names the panel and final judges behind the current places, for example `panel fable-5-2 x2, opus-5-5; final fable-5-2, opus-5-5`.

## Flow

```
SubvertedHeadlines INSERT stream -> ShadowRank/trigger.py (takes the shadow_rank_lock META item)
  -> ShadowRankPipeline state machine -> ShadowRank/pipeline.py:
       load -> submit -> poll -> process                (panel: write the running set)
            -> submit_final -> poll -> process_final    (final: order the front page)
            -> finalize
```

`finalize` releases the lock and starts another update if unjudged headlines remain. Headlines written on demand (`Deferred`) wait for the next update a scheduled fetch starts, same as the tournament.

A judge without a usable answer is dropped from its round, and the round goes on with the rest; the Lambda logs name the missing judge and why. Nothing is re-bought at full price, and there are deliberately no model fallbacks: a fallback would swap in a different judge. When no panel judge gives a usable answer, the run fails without a retry and the update's new headlines get another try in the next update. If a judge answered and the answer was unusable (a refusal, a reply that ran out of tokens, unparseable output), that counts against them, and after two such updates the ranker gives up on them, so a pool the judges won't rank can't hold back every update after it. The running set is written before the final round, so a final where no judge answers fails the run but leaves the set in the panel's order. A request the batch didn't answer (canceled at the three-hour limit, expired, errored) counts nothing, so those headlines retry until they age out. An error reading the batch's results fails Process with that error, and Step Functions retries it, which re-reads the results for free. A failed update posts why to the Telegram channel (for example `Shadow ranker failed: refusal (cyber)`), and `news shadow` warns about headlines still unjudged after a failed update or 12 hours.

## Grading it

`Scratch/grade_shadow.py` (`bin/news shadow`) takes each ranker's top 24 from the same headlines, the days `/today` ranks from that both have seen, and walks through blind A/B pairs where the two disagree. It waits while either ranker is mid-update, because the shadow's top places are stale between its panel and its final round. Each grade is tagged with the shadow ranker version, and the tally counts the current version's grades with earlier versions listed under it, so a change to the panel or final starts a fresh read. Within a version each headline is graded once, so the tally counts distinct headlines.

## Settings

On `ShadowRankPipelineFunction` in `template.yaml`: `SHADOW_RANK_PANEL` (comma-separated models, one per panel judge), `SHADOW_RANK_FINAL_JUDGES` (the same, for the final) and `SHADOW_RANK_EFFORT` (`high`, for every judge). The window, keep, top and final counts and the story cap live in `ranking.py`.
