"""
SubvertedHeadlines-stream trigger for the shadow ranker.

Thin starter: takes the shadow rank lock, then starts one ShadowRankPipeline
execution. When an update is already in flight, this exits — the running
execution checks for unjudged headlines before releasing the lock (see
pipeline.finalize).

The stream records are only a signal that new headlines exist; the pipeline
reads the table itself. The one thing read off them is the Deferred flag:
headlines written on demand (TelegramScoop) wait for the update the next
scheduled fetch sets off, so a batch made up entirely of those starts nothing.
"""

import json
import os
import uuid

import boto3

from lib import pipeline_lock

_sfn = boto3.client("stepfunctions")


def shadow_rank(event, context):
    records = (event or {}).get("Records") or []
    if records and all(_is_deferred(record) for record in records):
        print(f"All {len(records)} new headlines are deferred; leaving them for the next update.")
        return "Deferred"

    lock_token = pipeline_lock.acquire(pipeline_lock.SHADOW_RANK)
    if lock_token is None:
        print("Shadow ranker already running — the in-flight execution checks "
              "for unjudged headlines before finishing.")
        return "Shadow ranker already running"

    try:
        execution = _sfn.start_execution(
            stateMachineArn=os.environ["SHADOW_RANK_STATE_MACHINE_ARN"],
            name=f"update-{uuid.uuid4().hex[:8]}",
            input=json.dumps({"lock_token": lock_token}),
        )
    except Exception:
        pipeline_lock.release(pipeline_lock.SHADOW_RANK, lock_token)
        raise

    print(f"Started {execution['executionArn']}")
    return "Started shadow rank pipeline"


def _is_deferred(record: dict) -> bool:
    image = record.get("dynamodb", {}).get("NewImage") or {}
    return image.get("Deferred", {}).get("BOOL") is True
