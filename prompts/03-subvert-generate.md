# Subvert: generate

`Subvert/pipeline.py` · `build_generate_requests`. One call per angle, batched like the brainstorm, each returning 2 headlines. Shown here: the first angle of each story above.

Angles are the real ones the writers worked from, minus their keywords: headlines don't keep them, so the keywords line is empty here and carries two to four words in prod.

## A single story

- model: `claude-sonnet-5-5`
- max_tokens: `8000`
- output_config: `{"effort": "medium"}`

### User

~~~~text
Write 2 funny headlines based on this angle.

ORIGINAL HEADLINE: "A Japanese Journalist Who Loved Russia Is Now Being Held on Spy Charges"
CONTEXT: "Colleagues describe Yuki Imai as a dedicated reporter with a deep affection for Russian culture and history. He was detained in October, separating him from his wife and daughter.

[Photo: Yuki Imai in Japan in 2020.]"

COMEDIC ANGLE: Reversal: Russia finally loves him back
APPROACH: Play it as a romance that finally pays off. After years of one-sided devotion, Russia reciprocates in the only way it knows: it refuses to ever let him leave. The detention is written like a big romantic gesture from a possessive partner who cuts him off from his wife and daughter because it wants him all to itself.
KEYWORDS TO CONSIDER: 

Style guide:
- SimCity 2000 newspaper vibe (zany, pithy, satirical)
- If it's a pun, make sure it actually works phonetically
- If it rhymes, make sure it scans well
- Keep headlines punchy - no periods at the end unless it's multiple sentences
- It's OK to twist the meaning for comedic effect
- If the angle calls for profanity, keep the headline structure perfectly straight — one swear treated as normal copy, never winked at or piled on
- If the angle calls for alliteration, commit all the way — keep the run going as long as the headline still makes sense

Return as JSON array:
[{"headline": "..."}]
~~~~

## A mashup

- model: `claude-sonnet-5-5`
- max_tokens: `8000`
- output_config: `{"effort": "medium"}`

### User

~~~~text
Write 2 funny headlines based on this angle.

MASHUP: 2 real stories collide in one headline. Every angle and headline needs all of them; one that only uses a single story is a failed mashup.
STORY 1: "Dear Abby: Talkative Colleague Creates Continual Distractions"
CONTEXT: "Seeking advice on matters of life, family or protocol? Jeanne Phillips and the staff of Dear Abby are here to help."
STORY 2: "Silicon Valley’s A.I. Giants Have Become Prize Targets for Spies"
CONTEXT: "Even before the Jensen Huang scandal, intelligence officers and major tech firms worried about a growing threat from foreign adversaries. The Trump administration showed little interest.

[Photo: Major American technology companies have long been targets for foreign powers seeking to unlock their secrets, but the A.I. boom has raised the ante in the past half-decade.]"

COMEDIC ANGLE: Absurdist institutional: Dear Abby becomes national counterintelligence policy
APPROACH: With no interest from Washington, the column becomes the country's only AI security framework. Andrews McMeel Syndication is now technically a defense contractor, and Jeanne Phillips' advice to 'have a few gentle words with him privately' is the official federal response to foreign agents inside OpenAI. Play it in SimCity bureaucratic deadpan: the Pentagon cites the column by date, and the FBI forwards tips to a P.O. Box in Kansas City.
KEYWORDS TO CONSIDER: 

Style guide:
- SimCity 2000 newspaper vibe (zany, pithy, satirical)
- If it's a pun, make sure it actually works phonetically
- If it rhymes, make sure it scans well
- Keep headlines punchy - no periods at the end unless it's multiple sentences
- It's OK to twist the meaning for comedic effect
- If the angle calls for profanity, keep the headline structure perfectly straight — one swear treated as normal copy, never winked at or piled on
- If the angle calls for alliteration, commit all the way — keep the run going as long as the headline still makes sense

Return as JSON array:
[{"headline": "..."}]
~~~~
