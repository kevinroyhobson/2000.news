"""
Helpers for running LLM calls through Anthropic's Message Batches API.

No LLM interaction in this codebase sits on a live serving path, so all calls
go through batches (50% of standard token prices), orchestrated by Step
Functions. The pattern is always:

    1. A pipeline Lambda builds requests and calls submit_batch()
    2. The state machine polls check_batch_state() until the batch has ended,
       or gives up after MAX_POLLS and marks the stage timed_out
    3. The next pipeline Lambda calls resolve_batch(), which returns results
       keyed by custom_id and falls back to synchronous streamed calls for
       anything the batch didn't successfully complete — individual
       errored requests, or the whole batch on timeout

Because of step 3, callers must be able to rebuild the request list they
submitted. Requests are rebuilt rather than carried through Step Functions
state because the cached system prompts alone would exceed the 256KB
execution-state limit.
"""

import time
from concurrent.futures import ThreadPoolExecutor, as_completed


def submit_batch(client, requests) -> dict:
    """Submit requests and return a fresh batch-tracking dict for SFN state.

    requests: [{"custom_id": str, "params": {...messages.create kwargs...}}]
    """
    batch = client.messages.batches.create(requests=requests)
    print(f"[batches] Submitted {batch.id} ({len(requests)} requests)")
    return {
        "batch_id": batch.id,
        "status": batch.processing_status,
        "polls": 0,
        "timed_out": False,
    }


def check_batch_state(client, state) -> dict:
    """The check_batch pipeline action: refresh status, bump the poll counter."""
    batch = dict(state["batch"])
    remote = client.messages.batches.retrieve(batch["batch_id"])
    counts = remote.request_counts
    batch["status"] = remote.processing_status
    batch["polls"] = int(batch.get("polls", 0)) + 1
    print(
        f"[batches] {batch['batch_id']} poll #{batch['polls']}: {batch['status']} "
        f"(processing={counts.processing}, succeeded={counts.succeeded}, "
        f"errored={counts.errored})"
    )
    return {**state, "batch": batch}


def _cancel_and_drain(client, batch_id, timeout_seconds=180) -> bool:
    """Cancel a batch and wait for it to settle so partial results are readable."""
    try:
        client.messages.batches.cancel(batch_id)
    except Exception as e:
        print(f"[batches] Cancel of {batch_id} failed, continuing: {e}")
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if client.messages.batches.retrieve(batch_id).processing_status == "ended":
            return True
        time.sleep(5)
    print(f"[batches] {batch_id} did not settle after cancel")
    return False


def extract_text(message) -> str:
    """The answer lives in the first text block; with thinking enabled, the
    content list can open with a (possibly empty) thinking block."""
    for block in message.content:
        if getattr(block, "type", None) == "text":
            return block.text
    raise RuntimeError(_missing_answer(message))


def _missing_answer(message) -> str:
    if message.stop_reason == "refusal":
        category = message.stop_details.category if message.stop_details else None
        return f"refusal ({category or 'no category'})"
    return f"no text block (stop_reason={message.stop_reason})"


def _unanswered(result, batch) -> str:
    if result.type == "errored":
        error = result.error.error
        return f"batch result errored ({error.type}: {error.message})"
    if result.type == "canceled" and batch.get("timed_out"):
        return "batch timed out"
    return f"batch result {result.type}"


def _usage_dict(usage) -> dict:
    d = {"input_tokens": usage.input_tokens, "output_tokens": usage.output_tokens}
    for field in ("cache_creation_input_tokens", "cache_read_input_tokens"):
        value = getattr(usage, field, None)
        if value is not None:
            d[field] = value
    return d


def resolve_batch(client, batch, requests, sync_max_workers=8, sync_fallback=True) -> dict:
    """
    Collect a result for every request of a submitted batch.

    batch:    the batch-tracking dict from SFN state ({"batch_id", "timed_out", ...})
    requests: the same request list that was submitted (rebuilt by the caller)

    Returns {custom_id: {"text": str, "usage": dict, "via": "batch"|"sync"}}.
    Results stream back in arbitrary order, so everything is keyed by
    custom_id. Requests whose batch result is missing, errored, canceled,
    expired or without a text answer are retried synchronously at standard
    pricing; if the sync call also fails, the entry is {"error": str} and the
    caller decides how to degrade.

    With sync_fallback=False nothing runs at standard pricing, for callers
    that would rather fail than pay full price for an answer likely to come
    back the same. A request without a usable batch answer maps straight to
    {"error": reason, "answered": bool}, where answered means the model
    replied but without a text answer (a refusal, say), and an error reading
    the results propagates so a retry can read them again.
    """
    batch_id = batch["batch_id"]
    if batch.get("timed_out"):
        print(f"[batches] {batch_id} timed out — canceling to read what finished")
        _cancel_and_drain(client, batch_id)

    resolved = {}
    failures = {}
    try:
        for result in client.messages.batches.results(batch_id):
            if result.result.type == "succeeded":
                message = result.result.message
                try:
                    resolved[result.custom_id] = {
                        "text": extract_text(message),
                        "usage": _usage_dict(message.usage),
                        "via": "batch",
                    }
                except RuntimeError as e:
                    failures[result.custom_id] = {"error": str(e), "answered": True}
            else:
                if result.result.type == "errored":
                    print(f"[batches] {result.custom_id} errored: {result.result.error}")
                failures[result.custom_id] = {"error": _unanswered(result.result, batch),
                                              "answered": False}
    except Exception as e:
        print(f"[batches] Could not read results for {batch_id}: {e}")
        if not sync_fallback:
            raise
        # Results unreadable (e.g. cancel never settled): every request is a straggler.
    for custom_id, failure in failures.items():
        print(f"[batches] {custom_id}: {failure['error']}")

    stragglers = [r for r in requests if r["custom_id"] not in resolved]
    if stragglers and sync_fallback:
        print(f"[batches] Sync fallback for {len(stragglers)}/{len(requests)} requests")
        resolved.update(run_synchronously(client, stragglers, max_workers=sync_max_workers))
    for r in stragglers:
        resolved.setdefault(r["custom_id"], failures.get(r["custom_id"],
                                                         {"error": "no batch result", "answered": False}))

    return resolved


def _stream_to_completion(client, params):
    with client.messages.stream(**params) as stream:
        return stream.get_final_message()


def run_synchronously(client, requests, max_workers=8) -> dict:
    """Run requests as parallel calls at standard pricing.

    Each call streams because the SDK refuses non-streaming requests whose
    max_tokens leaves room for a long generation, which judges that think at
    length need.

    Returns the same {custom_id: {"text", "usage", "via": "sync"}} shape as
    resolve_batch; a failed request maps to {"error": str}.
    """
    resolved = {}
    with ThreadPoolExecutor(max_workers=min(max_workers, len(requests))) as pool:
        futures = {
            pool.submit(_stream_to_completion, client, r["params"]): r["custom_id"]
            for r in requests
        }
        for future in as_completed(futures):
            custom_id = futures[future]
            try:
                message = future.result()
                resolved[custom_id] = {
                    "text": extract_text(message),
                    "usage": _usage_dict(message.usage),
                    "via": "sync",
                }
            except Exception as e:
                print(f"[batches] Sync request failed for {custom_id}: {e}")
                resolved[custom_id] = {"error": str(e)}
    return resolved
