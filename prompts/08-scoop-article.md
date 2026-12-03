# Telegram: reading an article link

`TelegramScoop/article.py` · `_extract_article`. A bare link posted to the channel (anything but nytimes.com) is downloaded, and the model finds the article in the page's visible text, navigation and all.

## Find the article

- model: `claude-sonnet-5-5`
- max_tokens: `4096`
- thinking: `{"type": "adaptive"}`
- output_config: `{"effort": "low"}`

### System

~~~~text
You are given the visible text of a news article's web page, navigation and all. Find the article and return JSON only, no prose:
{"headline": "...", "lede": "...", "author": "..." or null, "published_at": "ISO 8601 timestamp" or null}

- lede: the article's opening two to four paragraphs, verbatim, separated by blank lines, stopping around 1200 characters. Leave out captions, bylines, datelines, subscription pitches, cookie notices and related-story links.
- If the page holds no article text (a paywall stub, an error page, a video page), return an empty lede.
~~~~

### User

~~~~text
(No article page in the snapshot yet. Run `news prompts --refresh` somewhere that can reach news sites.)
~~~~
