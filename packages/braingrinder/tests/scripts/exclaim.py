"""A script shipped with a grinder: `exclaim.py SRC DST [--times N]`."""

import argparse
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("src")
parser.add_argument("dst")
parser.add_argument("--times", type=int, default=1)
args = parser.parse_args()
text = Path(args.src).read_bytes().upper()
Path(args.dst).write_bytes(text + b"!" * args.times)
