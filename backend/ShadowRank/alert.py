"""Posts a failed shadow rank update to the Telegram channel."""

import html
import json
import os

from lib.telegram import send_message

_DETAIL_LIMIT = 500


def post_failure(error: dict, execution: str):
    send_message(os.environ["TELEGRAM_CHAT_ID"], failure_message(error, execution))


def failure_message(error: dict, execution: str) -> str:
    """error is the Step Functions error object a Catch writes: {"Error", "Cause"}."""
    kind = error.get("Error") or "Unknown error"
    detail = _cause_message(error.get("Cause") or "")[:_DETAIL_LIMIT]
    lines = ["<b>Shadow ranker update failed</b>",
             html.escape(f"{kind}: {detail}" if detail else kind)]
    if execution:
        lines.append(f"Execution {html.escape(execution)}")
    return "\n".join(lines)


def _cause_message(cause: str) -> str:
    """A Lambda error's Cause is JSON carrying errorMessage; other causes are plain text."""
    try:
        return json.loads(cause).get("errorMessage") or ""
    except (ValueError, AttributeError):
        return cause
