import importlib.util
import pathlib

BACKEND = pathlib.Path(__file__).resolve().parents[1]

spec = importlib.util.spec_from_file_location("render_prompts_module", BACKEND / "Scratch" / "render_prompts.py")
render_prompts = importlib.util.module_from_spec(spec)
spec.loader.exec_module(render_prompts)


def test_rendered_prompts_match_the_code():
    rendered = render_prompts.render_all(render_prompts.read_snapshot())
    on_disk = {path.name: path.read_text() for path in render_prompts.PROMPTS_DIR.glob("*.md")}

    out_of_date = sorted(name for name in rendered.keys() | on_disk.keys()
                         if rendered.get(name) != on_disk.get(name))
    assert out_of_date == [], "Run `news prompts` and commit prompts/."
