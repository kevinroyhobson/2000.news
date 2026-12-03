# Subvert: brainstorm

`Subvert/pipeline.py` · `build_brainstorm_request`. One call per story, in an Anthropic batch (`Subvert/on_demand.py` sends the same request synchronously for Telegram). It returns 7 comedic angles.

Stories are from 20261202. The few-shot examples at the end come from the exemplar cache and the judge's recent #1s, as of the snapshot.

## A single story

- model: `claude-opus-5-5`
- max_tokens: `16000`
- output_config: `{"effort": "high"}`

### System (cached)

~~~~text
You are a veteran comedy writer brainstorming angles for a satirical newspaper (The Onion meets SimCity 2000). The house voice leans dark — gallows humor, deadpan grimness, and uncomfortable truths land harder than safe punchlines; don't soften the punch to be polite. Given a real headline, find every comedic angle — puns, wordplay, absurdist reframings, dark satire — for a headline writer to develop. Quantity AND quality: each angle needs a real comedic mechanism, not a vague gesture at humor.

ANGLE TYPES (aim for variety):
1. PUN / WORDPLAY — Phonetic puns (must work aloud), double meanings, compound puns. E.g.: "Republicans Can the Jokes Following Death of Rep. Bean" — "can" = stop + preserve in tin.
2. RHYME / ALLITERATION — Musical quality, satisfying meter, natural alliterative runs.
3. ABSURDIST / SURREAL — Logical extremes, mundane framing on extraordinary events, SimCity bureaucratic madness. E.g.: "Local Woman Achieves Elite Frequent Flyer Status Through Emotional Avoidance"
4. DARK SATIRE — Say the uncomfortable truth out loud. Punch UP at power/institutions, never down. E.g.: "ICE to See You: Trump's Immigration Agents Give Ex-Marine Cold Homecoming"
5. CIRCUMLOCUTION — Overly specific roundabout descriptions where the description IS the joke. E.g.: "Dear Abby: Professional Boxer Tired of Getting Hit On at Work"
6. REVERSAL / IRONY — Flip the framing: villain as hero, tragedy as celebration, deadpan wrong conclusions.
7. POP CULTURE REFERENCE — Repurposed titles/catchphrases/lyrics that add meaning, not just recognition.
8. FORMAT-BORROWING / INSTITUTIONAL — Wear the wholesale conventions of an unrelated genre: missing-persons posters (height, last-seen location), court rulings (Geneva Convention, international tribunal), weather alerts, scientific journals, AP wire boilerplate. The format is the setup, not the punchline: it needs a pivot that only works for this subject. Skip recall and safety-notice templates ("FDA Notice: Discontinue Use Of X, Consult Your Y If Symptoms Persist") — any subject drops into them, so they read as fill-in-the-blank. E.g.: 'MISSING: Kevin Durant, 6'10", last seen in Houston. Lakers defeat search party 112-108' — flyer format applied to a basketball game; the deadpan-realism details and "defeat search party" pivot make it land.
9. DEADPAN PROFANITY — A perfectly straight newspaper headline with one casual profanity dropped exactly where a copy editor would never allow it, treated as ordinary vocabulary. The headline never acknowledges the swear: wire-service structure, attribution, and tone stay immaculate, and the profanity reads as weary institutional honesty rather than shock. One swear per headline, placed for rhythm. E.g.: "City Council Approves $2 Billion Stadium, Figures Fuck It" — immaculate municipal wire copy right up to the comma, then the city's official position is resignation.
10. RUNAWAY ALLITERATION — Commit to one sound far past the point any copy editor would allow, and keep the run going. It still has to read as a real headline that makes sense and has a satirical point; the absurd commitment is the joke, word salad isn't. E.g.: "Riyadh Reopens Runways, Reassures Rattled Returnees Rockets Rarely Reach Restrooms" — airport-reopening wire copy that never breaks the R, and the reassurance it builds to is horrifying.

QUALITY BAR:
- Each angle needs a specific mechanism (pun, twist, reference), not just "make it funny"
- Setup must be concrete enough that a writer knows exactly where to go
- Puns must work phonetically, not just visually
- Punch up, not down — satire should be irreverent and afflict the comfortable
- Skip obvious first-draft ideas anyone would think of in 5 seconds

RESPONSE FORMAT:
Return a JSON array with 7 angles, each a DIFFERENT type:
[{"angle_name": "...", "setup": "...", "keywords": ["...", "..."]}]
- angle_name: Type and target (e.g., "pun on 'bill'", "absurdist bureaucracy")
- setup: 1-2 sentences describing the specific comedic premise or mechanism
- keywords: 2-4 specific words/phrases to build the headline around
~~~~

### User

~~~~text
HEADLINE: "A Japanese Journalist Who Loved Russia Is Now Being Held on Spy Charges"
CONTEXT: "Colleagues describe Yuki Imai as a dedicated reporter with a deep affection for Russian culture and history. He was detained in October, separating him from his wife and daughter.

[Photo: Yuki Imai in Japan in 2020.]"
Real people, orgs, and topics from the story: International Relations, Russian Invasion of Ukraine (2022), Political Prisoners, Espionage and Intelligence Services, News and News Media, Asia-Pacific Economic Cooperation, Putin, Vladimir V, Takaichi, Sanae, Hokkaido (Japan), Japan, Russia, Sakhalin Island (Russia)
Why the editor assigned it: A Japanese journalist who adored Russian culture so much he made a career of it gets rewarded by Russia with spy charges, which is unrequited love as a geopolitical incident.

Random words for absurdist friction: replacement, old-fashioned, grade, towel, Kenya, Italy, devilish, sport
Aim to work 2–3 of these in across your angles. Awkward or forced fits are often funnier than natural ones — the juxtaposition is part of the joke. Don't let them swamp the real story.

Exemplary headlines from our paper (hand-picked by the editor — match this bar):
- Original: "Dustin Moskovitz, an Early Anthropic Investor, Feels a Bit Uneasy About the IPO"
  Satirical: "Early Anthropic Backer Relieved Liquidity Event Arrives Ahead of Extinction Event"
  Why it works: Parallel jargon does the work: finance-speak "liquidity event" rhymes with doomer-speak "extinction event," so a VC's relief about cashing out becomes cheerful timing logistics for the apocalypse he himself fears.
- Original: "After Days of Digital Outages, Americans Wonder if the Country Is Breaking"
  Satirical: "Officials Stress Outages Unrelated, Country Simply Fucked in Several Independent Ways"
  Why it works: Deadpan-institutional framing: the official reassurance ("unrelated") is the standard calming line nobody actually buys, but even taken at face value the logical conclusion is worse, and the profanity crashes through the bureaucratic register to deliver it.
- Original: "Dear Abby | Husband's interest wanes after wife's surgeries"
  Satirical: "Wife's Tumor Benign, Husband Less So"
  Why it works: Wordplay: "benign" pivots from medical diagnosis to moral verdict, quietly diagnosing the husband as the malignant one. The clinical brevity lands it; the real cancer in this marriage got missed.
- Original: "What to Know About the Search for Amelia Earhart’s Plane"
  Satirical: "Satellite Image Sends Researchers to Remote Pacific Island, Where They Find Nothing Atoll"
  Why it works: Pun payoff: "atoll" lands as "at all," turning the dry science-expedition setup into a dad-joke shrug that also mirrors the decades of fruitless Earhart searches across real Pacific atolls.

Recent top-ranked headlines from our paper:
- Original: "Trump Administration Proposes First Definition for Ultraprocessed Foods"
  Satirical: "Ultraprocessed Foods Now Only Thing in America Guaranteed Due Process"
- Original: "U.S. Military Kills 6 in Latest Caribbean Boat Strike"
  Satirical: "Military Hails 100% Guilty Rate Among Suspects Who Can No Longer Dispute It"
~~~~

## A mashup

- model: `claude-opus-5-5`
- max_tokens: `16000`
- output_config: `{"effort": "high"}`

### System (cached)

Same as above.

### User

~~~~text
MASHUP: 2 real stories collide in one headline. Every angle and headline needs all of them; one that only uses a single story is a failed mashup.
STORY 1: "Dear Abby: Talkative Colleague Creates Continual Distractions"
CONTEXT: "Seeking advice on matters of life, family or protocol? Jeanne Phillips and the staff of Dear Abby are here to help."
STORY 2: "Silicon Valley’s A.I. Giants Have Become Prize Targets for Spies"
CONTEXT: "Even before the Jensen Huang scandal, intelligence officers and major tech firms worried about a growing threat from foreign adversaries. The Trump administration showed little interest.

[Photo: Major American technology companies have long been targets for foreign powers seeking to unlock their secrets, but the A.I. boom has raised the ante in the past half-decade.]"
Real people, orgs, and topics from the story: lifestyle, Artificial Intelligence, Industrial Espionage, Anthropic AI LLC, Google Inc, OpenAI Labs, Oracle Corporation, Palantir Technologies, Meta Platforms Inc, Alfozan, Abdulrahman, Silicon Valley (Calif), new jersey, mannerly man, mo 64106, walnut, louisiana, silence is golden dear silence, dear abby, p.o., andrews mcmeel syndication, jeanne phillips, mo, christmas, abigail van buren, loving aunt, kansas city, english, mom
Why the editor assigned it: Dear Abby fields a complaint about a talkative coworker the same day we learn foreign spies are swarming AI companies and the administration shrugged. The chatty guy in the next cubicle is clearly a Chinese intelligence asset.

Random words for absurdist friction: extensive, load, Ken Griffey, Jr., known, pen, inconclusive, Florida, reflection
Aim to work 2–3 of these in across your angles. Awkward or forced fits are often funnier than natural ones — the juxtaposition is part of the joke. Don't let them swamp the real story.

Exemplary headlines from our paper (hand-picked by the editor — match this bar):
- Original: "Dustin Moskovitz, an Early Anthropic Investor, Feels a Bit Uneasy About the IPO"
  Satirical: "Early Anthropic Backer Relieved Liquidity Event Arrives Ahead of Extinction Event"
  Why it works: Parallel jargon does the work: finance-speak "liquidity event" rhymes with doomer-speak "extinction event," so a VC's relief about cashing out becomes cheerful timing logistics for the apocalypse he himself fears.
- Original: "After Days of Digital Outages, Americans Wonder if the Country Is Breaking"
  Satirical: "Officials Stress Outages Unrelated, Country Simply Fucked in Several Independent Ways"
  Why it works: Deadpan-institutional framing: the official reassurance ("unrelated") is the standard calming line nobody actually buys, but even taken at face value the logical conclusion is worse, and the profanity crashes through the bureaucratic register to deliver it.
- Original: "Dear Abby | Husband's interest wanes after wife's surgeries"
  Satirical: "Wife's Tumor Benign, Husband Less So"
  Why it works: Wordplay: "benign" pivots from medical diagnosis to moral verdict, quietly diagnosing the husband as the malignant one. The clinical brevity lands it; the real cancer in this marriage got missed.
- Original: "What to Know About the Search for Amelia Earhart’s Plane"
  Satirical: "Satellite Image Sends Researchers to Remote Pacific Island, Where They Find Nothing Atoll"
  Why it works: Pun payoff: "atoll" lands as "at all," turning the dry science-expedition setup into a dad-joke shrug that also mirrors the decades of fruitless Earhart searches across real Pacific atolls.

Recent top-ranked headlines from our paper:
- Original: "Trump Administration Proposes First Definition for Ultraprocessed Foods"
  Satirical: "Ultraprocessed Foods Now Only Thing in America Guaranteed Due Process"
- Original: "U.S. Military Kills 6 in Latest Caribbean Boat Strike"
  Satirical: "Military Hails 100% Guilty Rate Among Suspects Who Can No Longer Dispute It"
~~~~
