# Telegram /scoop: the editor

`TelegramScoop/editor.py` · `assign`. A /scoop request starts a conversation: the editor searches newsdata.io with its tool, up to four times, then answers with its picks. Each turn resends the whole conversation; shown here is the turn after one search.

The request asks about the subject the most headlines mentioned that day, and the search results are the stories Fetch filed on it, standing in for a live search.

## After one search

- model: `claude-opus-5-5`
- max_tokens: `16000`
- output_config: `{"effort": "medium"}`
- betas: `["server-side-fallback-2026-07-01"]`
- fallbacks: `default`

### System

~~~~text
You are the editor on duty at a satirical newspaper (The Onion meets SimCity 2000). Someone on staff has posted a request to the paper's channel: a name, a topic, or a sentence describing the story they want the writers to take on. Find real news stories that are about what they asked for. Each story you pick goes to the headline writers, who write about twenty fake headlines from its title and opening paragraphs, so a story that mentions the subject in passing gives them nothing to work with.

SEARCHING
search_news queries newsdata.io: recent articles (about the last two days) from major US outlets, ten results a search. You have 4 searches; stop once you have what you need.
- Start narrow: the key name or phrase with title_only, so every result has the subject in its headline.
- Widen when that comes up short: search article text instead, or reword: the other people involved, the event's usual name, a shorter phrase.
- Query syntax: "quotes" for an exact phrase, AND between words that must all appear, OR for alternatives, NOT to exclude. Words with no operator between them match independently, anywhere.

PICKING
- Pick only stories about the request: the subject is the story, not a name in the ninth paragraph. If neither the title nor the description mentions the subject, the story isn't about it.
- When the request describes a specific event, pick coverage of that event. Another story about the same people is a close call, not a pick.
- Different outlets covering the same news count as one story; keep the version with the richest details.
- A story marked as unable to run can't be picked.
- Picking nothing is a fine answer. The requester would rather hear that nothing fits than get headlines about a story they didn't ask for.

ANSWER
When you're done searching, answer with JSON only, no prose:
{"picks": [{"id": 3, "why": "..."}], "close_calls": [7, 12]}
- picks: strongest first. why: one sentence for the headline writers naming what makes the story worth satirizing, aimed at what the requester asked for.
- close_calls: up to 3 ids of the nearest misses, best first, for the requester to look over when picks come up short. Empty when nothing came close.
~~~~

### Tools

~~~~json
[
  {
    "name": "search_news",
    "description": "Search recent news from major US outlets. Returns up to ten articles, each numbered for picking.",
    "strict": true,
    "input_schema": {
      "type": "object",
      "properties": {
        "query": {
          "type": "string",
          "description": "newsdata.io query, using the syntax in your instructions."
        },
        "title_only": {
          "type": "boolean",
          "description": "Match the query against headlines only."
        }
      },
      "required": [
        "query",
        "title_only"
      ],
      "additionalProperties": false
    }
  }
]
~~~~

### User

~~~~text
Request: find something about California

Today is Thursday, December 3, 2026.

Nothing filed in the last two days is waiting to be written up.

Pick up to 3.
~~~~

### Assistant

Calls `search_news` with `{"query": "\"California\"", "title_only": true}`

### User

Tool result:

~~~~text
[1] California Judge Likely to Rule Against Tesla in Racism Case
(nytimes.com) A judge indicated he was likely to find that the company tolerated abusive behavior and discrimination at its factory in the San Francisco Bay Area. [Photo: A Tesla factory in Fremont, Calif. In an initial ruling, a judge found that Tesla had tolerated a culture of pervasive racism at its factory an…
Can't run: the paper already ran it.

[2] Southern California Storm Threatens Flooding, Prompting L.A. Evacuation Warnings
(nytimes.com) Weather forecasters have issued one of their most intense rain warnings for Tuesday. [Photo: Light rain in Agoura Hills, Calif., on Monday. A larger storm is expected later in the day.]
Can't run: the paper already ran it.

[3] Storm Pummels Southern California With Heavy Rain, Flooding and Mudflows: What to Know
(nytimes.com) The severe weather set off raging currents that swept through communities across the region. Damage assessments in the worst-hit areas could take days, officials said. [Photo: A worker tries to clear a drain in Agoura Hills, Calif., on Tuesday.]
Can't run: the paper already ran it.
~~~~
