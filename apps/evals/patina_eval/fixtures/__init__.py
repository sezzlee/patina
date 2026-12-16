"""Offline input to the quotation generator. Only fetch.py handles raw records."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
SNAPSHOT = DATA / "snapshot.json"
CACHE = ROOT / ".data-cache"


def read_snapshot():
    return json.loads(SNAPSHOT.read_text())


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
