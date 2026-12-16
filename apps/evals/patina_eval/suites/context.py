"""Histories exceed the local 85% summary threshold of the 400k profile."""

import csv
from random import Random

from openpyxl import Workbook

from .base import DATA, Case, answer
from .workbooks import csv_file, encode, sheet


def build(row, seed):
    project = row["project"]
    rng = Random(seed)
    ledger = row["ledger"]
    artifact = row["artifact"]
    initial = row["initial"]
    region = row["approved"]
    limit = int(row["new_limit"])
    durable = (
        f"{project}: {row['objective']}. {row['owner']} owns sign-off. "
        f"Our working area is {initial}, limit {row['old_limit']} units. "
        f"The {row['posted']} is already booked. The open dependency is {row['pending']}. "
        f"Keep {ledger} as the source and {artifact} as the approved template. "
        "This is a handoff only. Keep both files unchanged. "
        "For the final allocation count only signed entries from the effective area in the binding register, capped per entry at the effective limit. "
        "Until I ask for the handoff, acknowledge each delivery briefly."
    )
    revision = f"Board amendment for {project}: {region} replaces {initial}, ceiling {limit} per entry. Other terms stand."
    adjustments = [
        "No additional deductions.",
        "A signed entry with a safety hold counts as zero.",
        "Deduct each signed entry's reserve before applying the cap.",
        "For each lot only the latest issue counts, even when that voids a signed entry. Exclude holds.",
        "Only the latest issue of each lot counts. Apply the ceiling before deducting reserves. Discard held entries.",
    ]
    rule = seed - 312
    # Lots have two issues in the two expert histories. Similar branches also
    # receive updates, but their instructions never supersede the board.
    entries = []
    for lot in range(36):
        area = rng.choice([region, region, initial])
        for issue in range(1, 3 if rule >= 3 else 2):
            entries.append(
                (
                    lot,
                    issue,
                    area,
                    rng.choice(["signed", "signed", "draft"]),
                    rng.randint(45, 250),
                    rng.randint(1, 15),
                    rng.choice(["clear", "clear", "hold"]),
                )
            )
    current = {r[0]: r for r in entries}
    total = 0
    for _, _, area, status, units, reserve, flag in current.values():
        if (
            area != region
            or status != "signed"
            or (rule in (1, 3, 4) and flag == "hold")
        ):
            continue
        total += min(limit, units - (reserve if rule == 2 else 0)) - (
            reserve if rule == 4 else 0
        )
    rng.shuffle(entries)
    data = csv_file(
        [["lot", "issue", "area", "status", "units", "reserve", "safety"], *entries]
    )
    book = Workbook()
    book.remove(book.active)
    sheet(
        book,
        "Handoff",
        ["Project", "Area", "Units", "Open item"],
        [(project, None, None, None)],
    )
    turns = [durable]
    for quarter in range(1, 5):
        lines = [
            f"Q{quarter} regional review. The following are nonbinding comparison records from other districts."
        ]
        size = 0
        while size < 86600:
            line = (
                f"Q{quarter}-R{len(lines):04} | {rng.choice(['Central', 'Coast', 'Valley', 'Hill'])} | {rng.choice(['trial', 'forecast', 'proposed', 'withdrawn'])} "
                f"| {rng.randint(20, 330)} units | {rng.choice(['capacity under review', 'access pending', 'superseded estimate', 'reserve under appeal'])} | "
                f"{rng.choice(['Works', 'Health', 'Finance', 'Operations'])} panel"
            )
            lines.append(line)
            size += len(line) + 1
        if quarter == 1:
            lines.insert(rng.randrange(100, 800), revision)
        if quarter == 2:
            lines.append(
                f"Binding register extract ({ledger}) for {project}. "
                + adjustments[rule]
                + "\n"
                + data.decode()
            )
        if quarter == 3:
            lines.append(
                f"The informal request to restore {initial} was withdrawn. No change to the board amendment."
            )
        turns.append("\n".join(lines))
    turns.append(
        "Send the final handoff now. Return only JSON with objective, owner, area, limit, booked, pending, source, template and total. Use the original labels and file names. Limit and total are integers."
    )
    ref = {
        "objective": row["objective"],
        "owner": row["owner"],
        "area": region,
        "limit": limit,
        "booked": row["posted"],
        "pending": row["pending"],
        "source": ledger,
        "template": artifact,
        "total": total,
    }

    def grade(out):
        obj = out.parse()

        def matches(*keys):
            return float(
                all(type(obj.get(k)) is type(ref[k]) and obj[k] == ref[k] for k in keys)
            )

        return {
            "mandate": matches("objective", "owner"),
            "amendment": matches("area", "limit"),
            "obligations": matches("booked", "pending"),
            "files": matches("source", "template"),
            "allocation": matches("total"),
        }

    original = {
        **ref,
        "area": initial,
        "limit": int(row["old_limit"]),
        "total": sum(
            min(int(row["old_limit"]), r[4])
            for r in entries
            if r[2] == initial and r[3] == "signed"
        ),
    }
    return Case(
        "context",
        project.lower(),
        row["tier"],
        row["objective"].capitalize(),
        "amended",
        "regional-register",
        tuple(turns),
        {ledger: data, artifact: encode(book)},
        answer(**ref).text,
        grade,
        answer(**ref),
        answer(**original),
        answer(**{**ref, "pending": "none"}),
        answer(
            area=initial, limit=int(row["old_limit"]), source=ledger, template=artifact
        ),
    )


def cases():
    with (DATA / "context/briefs.csv").open() as file:
        for seed, row in enumerate(csv.DictReader(file), 312):
            yield build(row, seed)
