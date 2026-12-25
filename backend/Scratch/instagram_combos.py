#!/usr/bin/env python3
"""
Render a pair of 2000.news headlines as Instagram posts every way they go
together: each headline on top, with the photo on the left and on the right.
Each of the four gets its own random paper name.

The deployed InstagramRender Lambda draws them, so they're in Times New Roman
wherever this runs.

Usage (from backend/ with venv active):
    python3 Scratch/instagram_combos.py <permalink> <permalink>

Images land in <repo>/instagram/.
"""

import argparse
import base64
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from itertools import permutations, product
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from TelegramScoop.commands import headline_key, permalink_key  # noqa: E402

RENDER_FUNCTION = 'news-2000-InstagramRender'
OUT_DIR = Path(__file__).resolve().parents[2] / 'instagram'


def permalink(url):
    if not permalink_key(url):
        raise argparse.ArgumentTypeError(f"not a headline permalink: {url}")
    return url


def combos(pair):
    return [{'lead': lead, 'second': second, 'image_side': image_side}
            for (lead, second), image_side in product(permutations(pair), ['left', 'right'])]


def file_name(combo):
    return f"{headline_name(combo['lead'])}-over-{headline_name(combo['second'])}-photo-{combo['image_side']}.jpg"


def headline_name(url):
    _, headline_id, is_real = headline_key(url)
    return f'{headline_id}-real' if is_real else headline_id


def render(client, combo):
    response = client.invoke(FunctionName=RENDER_FUNCTION, Payload=json.dumps(combo))
    result = json.load(response['Payload'])
    if 'FunctionError' in response:
        raise RuntimeError(f"{RENDER_FUNCTION} failed on {combo}: {result}")
    return result


def render_to_file(client, combo):
    post = render(client, combo)
    path = OUT_DIR / file_name(combo)
    path.write_bytes(base64.b64decode(post['Jpeg']))
    return f"{post['PaperName']}: {path}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('pair', nargs=2, type=permalink, metavar='permalink',
                        help='e.g. https://www.2000.news/20261021/5c31ed2b')
    pair = parser.parse_args().pair

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    client = boto3.client('lambda', region_name='us-east-2')
    with ThreadPoolExecutor() as pool:
        for line in pool.map(lambda combo: render_to_file(client, combo), combos(pair)):
            print(line)


if __name__ == '__main__':
    main()
