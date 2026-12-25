"""Render one Instagram post for a caller elsewhere, like a cloud session
running `news combos`, which has neither Times New Roman nor access to every
site the photos come from.

Takes {"lead": permalink, "second": permalink, "image_side": "left"|"right"}
and returns the post's paper name and its JPEG in base64.
"""

import base64

from Instagram import render
from TelegramScoop.commands import headline_key


def handler(event, context):
    paper = render.fetch_post_paper(headline_key(event["lead"]), headline_key(event["second"]))
    jpeg = render.render_post(paper, event["image_side"])
    return {"PaperName": paper["PaperName"], "Jpeg": base64.b64encode(jpeg).decode()}
