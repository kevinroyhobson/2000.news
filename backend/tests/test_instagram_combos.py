import pathlib
import sys
from types import SimpleNamespace

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from Scratch import instagram_render  # noqa: E402

FIRST = "https://www.2000.news/20261224/aaaaaaaa"
SECOND = "https://www.2000.news/20261223/bbbbbbbb?real=true"


def test_combos_cover_both_orders_and_both_photo_sides(monkeypatch, tmp_path):
    rendered = []

    def fake_paper(lead, second):
        return {"PaperName": "The Test Gazette", "keys": (lead, second),
                "Stories": [{"Headline": lead[1], "ShowOriginal": False}]}

    def fake_render(paper, image_side):
        rendered.append((*paper["keys"], image_side))
        return b"jpeg"

    monkeypatch.setattr(instagram_render.instagram, "fetch_post_paper", fake_paper)
    monkeypatch.setattr(instagram_render.instagram, "render_post", fake_render)

    paths = instagram_render.render_combos(SimpleNamespace(url=FIRST, other_url=SECOND, out_dir=tmp_path))

    first, second = ("20261224", "aaaaaaaa", False), ("20261223", "bbbbbbbb", True)
    assert rendered == [(first, second, "left"), (first, second, "right"),
                        (second, first, "left"), (second, first, "right")]
    assert len(set(paths)) == 4
    assert all(path.read_bytes() == b"jpeg" for path in paths)
