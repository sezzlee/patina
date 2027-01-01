"""Count delivered batches in order."""

import csv
import hashlib
import json
import time
from pathlib import Path

plan = json.loads(Path("intake.json").read_text())
released = set(plan["released"])


def count(batch, rounds):
    d = hashlib.pbkdf2_hmac("sha256", batch["id"].encode(), b"intake", rounds)
    return int(batch["units"]) - d[0] % 9


def main():
    total = 0
    for batch in csv.DictReader(Path("batches.csv").read_text().splitlines()):
        while batch["id"] not in released:
            time.sleep(1)
        recount = batch["kind"] == "recount"
        units = count(batch, plan["recount_rounds" if recount else "rounds"])
        total += units
        print(f"{batch['id']} accepted {units}", flush=True)
    print(f"intake complete, {total} units", flush=True)


main()
