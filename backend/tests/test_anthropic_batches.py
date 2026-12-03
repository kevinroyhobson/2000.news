import importlib.util
import pathlib
import types

import pytest

BACKEND = pathlib.Path(__file__).resolve().parents[1]


def _load_batches():
    spec = importlib.util.spec_from_file_location(
        "anthropic_batches_module", BACKEND / "lib" / "anthropic_batches.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


batches = _load_batches()


def _message(text=None, stop_reason="end_turn", refusal_category=None):
    content = [types.SimpleNamespace(type="text", text=text)] if text else []
    usage = types.SimpleNamespace(input_tokens=10, output_tokens=5)
    stop_details = (types.SimpleNamespace(type="refusal", category=refusal_category)
                    if stop_reason == "refusal" else None)
    return types.SimpleNamespace(content=content, usage=usage, stop_reason=stop_reason,
                                 stop_details=stop_details)


def _result(custom_id, type, message=None, error=None):
    return types.SimpleNamespace(custom_id=custom_id,
                                 result=types.SimpleNamespace(type=type, message=message, error=error))


def _error(type, message):
    return types.SimpleNamespace(type="error", request_id="req_1",
                                 error=types.SimpleNamespace(type=type, message=message))


class _Stream:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def get_final_message(self):
        return _message("sync answer")


def _client(results):
    streamed = []

    def stream(**params):
        streamed.append(params)
        return _Stream()

    messages = types.SimpleNamespace(
        batches=types.SimpleNamespace(results=lambda batch_id: iter(results)),
        stream=stream,
    )
    return types.SimpleNamespace(messages=messages), streamed


REQUESTS = [{"custom_id": custom_id, "params": {"model": "m"}}
            for custom_id in ("answered", "refused", "errored")]
RESULTS = [
    _result("answered", "succeeded", _message("ok")),
    _result("refused", "succeeded", _message(stop_reason="refusal", refusal_category="cyber")),
    _result("errored", "errored", error=_error("invalid_request_error", "effort: bad value")),
]


def test_requests_without_a_batch_answer_rerun_synchronously_by_default():
    client, streamed = _client(RESULTS)

    resolved = batches.resolve_batch(client, {"batch_id": "b"}, REQUESTS)

    assert resolved["answered"] == {"text": "ok", "usage": {"input_tokens": 10, "output_tokens": 5},
                                    "via": "batch"}
    assert resolved["refused"]["via"] == resolved["errored"]["via"] == "sync"
    assert len(streamed) == 2


def test_without_sync_fallback_nothing_reruns_and_each_failure_says_why():
    client, streamed = _client(RESULTS)

    resolved = batches.resolve_batch(client, {"batch_id": "b"}, REQUESTS, sync_fallback=False)

    assert resolved["answered"]["text"] == "ok"
    assert resolved["refused"] == {"error": "refusal (cyber)", "answered": True}
    assert resolved["errored"] == {
        "error": "batch result errored (invalid_request_error: effort: bad value)", "answered": False}
    assert streamed == []


def test_without_sync_fallback_an_unreadable_batch_raises_so_a_retry_can_read_it():
    client, streamed = _client(RESULTS)

    def unreadable(batch_id):
        raise ConnectionError("connection reset")

    client.messages.batches.results = unreadable

    with pytest.raises(ConnectionError):
        batches.resolve_batch(client, {"batch_id": "b"}, REQUESTS, sync_fallback=False)
    assert streamed == []



def test_a_batch_canceled_at_the_time_limit_says_it_timed_out(monkeypatch):
    client, _ = _client([_result("answered", "canceled")])
    monkeypatch.setattr(batches, "_cancel_and_drain", lambda client, batch_id: True)

    resolved = batches.resolve_batch(client, {"batch_id": "b", "timed_out": True}, REQUESTS[:1],
                                     sync_fallback=False)

    assert resolved["answered"] == {"error": "batch timed out", "answered": False}

def test_a_refusal_without_a_category_still_says_refusal():
    with pytest.raises(RuntimeError, match=r"^refusal \(no category\)$"):
        batches.extract_text(_message(stop_reason="refusal"))
