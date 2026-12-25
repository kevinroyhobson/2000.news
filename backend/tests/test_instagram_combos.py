import base64
import io
import json
import pathlib
import sys
import types
from unittest import mock

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from Instagram import render_function  # noqa: E402

with mock.patch.dict(sys.modules, {"boto3": types.ModuleType("boto3")}):
    from Scratch import instagram_combos  # noqa: E402

FIRST = "https://www.2000.news/20261224/aaaaaaaa"
SECOND = "https://www.2000.news/20261223/bbbbbbbb?real=true"


class FakeLambda:
    def __init__(self, result, error=None):
        self.response = {"Payload": io.BytesIO(json.dumps(result).encode())}
        if error:
            self.response["FunctionError"] = error

    def invoke(self, **kwargs):
        return self.response


def test_combos_cover_both_orders_and_both_photo_sides():
    combos = instagram_combos.combos([FIRST, SECOND])
    assert [(c["lead"], c["second"], c["image_side"]) for c in combos] == [
        (FIRST, SECOND, "left"), (FIRST, SECOND, "right"),
        (SECOND, FIRST, "left"), (SECOND, FIRST, "right")]
    assert len({instagram_combos.file_name(c) for c in combos}) == 4


def test_a_headline_and_its_real_version_get_separate_files():
    combos = instagram_combos.combos([FIRST, f"{FIRST}?real=true"])
    assert len({instagram_combos.file_name(c) for c in combos}) == 4


def test_a_failed_render_raises():
    client = FakeLambda({"errorMessage": "No headline"}, error="Unhandled")
    with pytest.raises(RuntimeError, match="No headline"):
        instagram_combos.render(client, instagram_combos.combos([FIRST, SECOND])[0])


def test_the_function_renders_what_the_combo_asks_for(monkeypatch):
    asked = {}

    def fetch_post_paper(lead, second):
        asked.update(lead=lead, second=second)
        return {"PaperName": "The Test Gazette"}

    def render_post(paper, image_side):
        asked["image_side"] = image_side
        return b"jpeg"

    monkeypatch.setattr(render_function.render, "fetch_post_paper", fetch_post_paper)
    monkeypatch.setattr(render_function.render, "render_post", render_post)

    result = render_function.handler({"lead": FIRST, "second": SECOND, "image_side": "right"}, None)

    assert asked == {"lead": ("20261224", "aaaaaaaa", False), "second": ("20261223", "bbbbbbbb", True),
                     "image_side": "right"}
    assert result == {"PaperName": "The Test Gazette", "Jpeg": base64.b64encode(b"jpeg").decode()}
