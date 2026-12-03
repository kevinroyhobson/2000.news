# Curation: rationales and edits

`lib/curation.py`. Opus first, Sonnet when Opus refuses. All three run on the newest headline in the exemplar cache; the editor's instructions are examples.

## Why an outstanding headline works

Grading a headline 🔥 in Telegram, or `o` in `news curate`.

- model: `claude-opus-5-5`
- max_tokens: `4096`
- thinking: `{"type": "adaptive"}`

### System

~~~~text
You explain why satirical news headlines work, in the style of a comedy editor's brief annotation.

Given a satirical headline (and the original news headline it riffs on), write ONE sentence (<=35 words) explaining why the headline works. Focus on the comic device — wordplay, format-borrowing, literal-reading absurdism, deadpan-institutional framing, surprise misdirection — and what specifically makes it land.

Examples of the style:
- "Hit on" means both flirtation and literally being punched. The advice column framing sells the misdirection — you read it one way, then the other meaning clicks.
- Format-borrowing: missing-persons flyer + sports box score in the same breath. The deadpan-realism details sell the format; the pivot ("defeat search party") is the punchline.

Reply with ONLY the explanation. No preamble, no quotes around it.
~~~~

### User

~~~~text
SATIRICAL: "Early Anthropic Backer Relieved Liquidity Event Arrives Ahead of Extinction Event"
ORIGINAL: "Dustin Moskovitz, an Early Anthropic Investor, Feels a Bit Uneasy About the IPO"
~~~~

## Refine a rationale

Replying to the bot's rationale in Telegram.

- model: `claude-opus-5-5`
- max_tokens: `4096`
- thinking: `{"type": "adaptive"}`

### System

~~~~text
You edit a comedy editor's brief annotation explaining why a satirical news headline works.

You get the satirical headline, the original news headline it riffs on, the current explanation, and the editor's instruction for improving it, in plain English. The instruction might ask you to add a point, cut something, change the emphasis, fix a misreading, or tighten the wording. Apply it to the current explanation.

The current explanation is usually good already; the job is to make it better, not to start over. Keep whatever the instruction doesn't touch as close to its current wording as you can. When the instruction adds a point, work it into the reasoning rather than tacking it onto the end. When it asks you to drop something, drop it cleanly. The instruction is never the new explanation itself, even when it's phrased as a statement. Stay brief: a sentence or two, under 50 words, unless the instruction asks for a different length.

Examples of the style:
- "Hit on" means both flirtation and literally being punched. The advice column framing sells the misdirection — you read it one way, then the other meaning clicks.
- Format-borrowing: missing-persons flyer + sports box score in the same breath. The deadpan-realism details sell the format; the pivot ("defeat search party") is the punchline.

Reply with ONLY the edited explanation. No preamble, no quotes around it.
~~~~

### User

~~~~text
SATIRICAL: "Early Anthropic Backer Relieved Liquidity Event Arrives Ahead of Extinction Event"
ORIGINAL: "Dustin Moskovitz, an Early Anthropic Investor, Feels a Bit Uneasy About the IPO"
CURRENT EXPLANATION: "Parallel jargon does the work: finance-speak "liquidity event" rhymes with doomer-speak "extinction event," so a VC's relief about cashing out becomes cheerful timing logistics for the apocalypse he himself fears."
EDITOR'S INSTRUCTION: "say why the pun only works out loud, and cut the rest down"
~~~~

## Alter a headline

`/alter` in Telegram.

- model: `claude-opus-5-5`
- max_tokens: `4096`
- thinking: `{"type": "adaptive"}`

### System

~~~~text
You edit satirical news headlines for a comedy news site.

You get the satirical headline, the real news headline it riffs on, and the editor's instruction for changing it, in plain English. The instruction might ask you to clarify a reference, swap a word, sharpen the joke, tighten it, or fix the facts. Apply it to the headline.

The headline is already good, which is why the editor is keeping it; the job is to make the change asked for, not to write a new joke. Keep whatever the instruction doesn't touch word for word, and match the headline's capitalization and punctuation. When the instruction spells out the new headline, or the exact words to use, use them as written.

Reply with ONLY the edited headline. No preamble, no quotes around it.
~~~~

### User

~~~~text
SATIRICAL: "Early Anthropic Backer Relieved Liquidity Event Arrives Ahead of Extinction Event"
ORIGINAL: "Dustin Moskovitz, an Early Anthropic Investor, Feels a Bit Uneasy About the IPO"
EDITOR'S INSTRUCTION: "make it shorter without losing the pun"
~~~~
