"""Posts a failed shadow rank update to the Telegram channel."""

import html
import json
import os

from lib.telegram import send_message

_JUDGE_FAILURES = {"UnusableRanking", "UnansweredPass"}


def post_failure(error: dict):
    send_message(os.environ["TELEGRAM_CHAT_ID"], failure_message(error))


def failure_message(error: dict) -> str:
    """error is the Step Functions error object a Catch writes: {"Error", "Cause"}.
    A judge pass that failed says why (a refusal and its category, say);
    anything else is named by its error type, and the console has the rest."""
    kind = error.get("Error") or "unknown error"
    reason = _lambda_error_message(error.get("Cause")) if kind in _JUDGE_FAILURES else kind
    return f"Shadow ranker failed: {html.escape(reason or kind)}"


def _lambda_error_message(cause) -> str:
    try:
        return json.loads(cause).get("errorMessage", "")
    except (TypeError, ValueError, AttributeError):
        return ""
