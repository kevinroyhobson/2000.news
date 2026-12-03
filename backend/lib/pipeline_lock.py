"""
Advisory locks that serialize pipeline executions, one lock per pipeline.

Each lock is a META item in SubvertedHeadlines (YearMonthDay='META' keeps it
out of day queries, alongside the outstanding_exemplars item). acquire()
returns an owner token, and refresh/release only act while that token still
owns the lock, so a run that outlives its expiry cannot disturb the lock of
the run that took over. The state machines release their lock on success and
on their error path; the expiry lets a new run take over after a crash that
skipped both.
"""

import time
import uuid

import boto3
from botocore.exceptions import ClientError

_headlines_table = boto3.resource("dynamodb").Table("SubvertedHeadlines")

# One global tournament lock rather than one per day: every run's cross-day
# pass clears and rewrites CrossDayRank across a 3-day window, so concurrent
# runs, even for different days, would interleave destructively on the days
# their windows share.
TOURNAMENT = "tournament_lock"
# The shadow ranker rewrites one running set of ShadowRanks, so two runs at
# once would each overwrite the other's keepers.
SHADOW_RANK = "shadow_rank_lock"

LOCK_TTL_SECONDS = 12 * 3600


def _key(name: str) -> dict:
    return {"YearMonthDay": "META", "HeadlineId": name}


def acquire(name: str):
    """Take the lock. Returns an owner token, or None while another run
    holds an unexpired lock."""
    token = uuid.uuid4().hex
    now = int(time.time())
    try:
        _headlines_table.put_item(
            Item={**_key(name), "OwnerToken": token,
                  "ExpiresAt": now + LOCK_TTL_SECONDS},
            ConditionExpression="attribute_not_exists(HeadlineId) OR ExpiresAt < :now",
            ExpressionAttributeValues={":now": now},
        )
        return token
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return None
        raise


def refresh(name: str, token: str):
    """Extend the lock's expiry. A no-op unless token still owns the lock."""
    try:
        _headlines_table.update_item(
            Key=_key(name),
            UpdateExpression="SET ExpiresAt = :expires",
            ConditionExpression="OwnerToken = :token",
            ExpressionAttributeValues={
                ":expires": int(time.time()) + LOCK_TTL_SECONDS,
                ":token": token,
            },
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise


def release(name: str, token: str):
    """Release the lock. A no-op unless token still owns the lock."""
    try:
        _headlines_table.delete_item(
            Key=_key(name),
            ConditionExpression="OwnerToken = :token",
            ExpressionAttributeValues={":token": token},
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
