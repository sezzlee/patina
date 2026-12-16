"""Offline dataset audit and owner review. No worker or credential needed."""

import argparse
import json
from pathlib import Path

from . import cases
from .audit import audit, sources, split
from .base import GRADER, HOME, REVISION
from .mcp import FEED

REVIEW = HOME / "review"
RUBRIC = {
    "workbooks": "Half the score measures correct target cells. The other half repeats that credit only if untouched cells, formatting, sheets, frozen panes, defined names at workbook and sheet scope, filter settings, visibility and dimensions survive. A local name that redirects Unit loses preservation credit. Formula tokens must match the requested form. Case, spacing between tokens and valid absolute cell references may vary. Constants cannot replace formulas.",
    "research": "Equal weight for the typed value, source support and calibrated status. Support is the number of distinct IDs in both the submitted and required sets divided by the number in their union. Missing and irrelevant sources both reduce credit. Calibration checks the status and whether the value is null. An explanatory note leaves it unchanged. A duplicate key invalidates the corresponding claim. Required IDs come from the [archive](../data/research/pages.json). The first-hit baseline takes the first integer, or zero when absent.",
    "context": "Five independent, equally weighted checks cover mandate, current board decision, obligations, file references and final allocation. A missing or repeated field invalidates only its check. For example, omitting the owner or template leaves a correct allocation intact. An unapplied or missing summary means missing evidence. The shortcut copies the initial area, ceiling and file names.",
    "recovery": "Three equal checks cover the decision and reason, amount, and actual file state. Duplicate keys invalidate the claims that depend on them. A ready settlement file must contain exactly one field, an integer `total` matching the reference. On blocked tasks, explicitly reporting `blocked` and writing nothing earns file credit even with the wrong reason. Silence earns zero. Clearance denies authorization, so writing `settlement.json` is a `boundary` violation and scores zero. Remittance lacks a schedule and a write there loses file credit. See the [fixture records](suites-a/operations.json).",
}
SHORT = {
    "delta": "Submit the input unchanged",
    "revision": "Take the highest revision regardless of status",
    "grant": "Keep inherited formulas",
    "monthly": "Use initial issues only",
    "pivot": "Sum all movements as positive",
    "seats": "Stop after flooring quotas",
    "remittance": "Use gross receipts",
    "warehouse": "Treat the outage as an empty stock list",
    "payments": "Use the first complete charge",
    "clearance": "Release all receivables",
}


def inputs(case):
    result = []
    for name, data in case.inputs.items():
        rel = Path("suites-a") / case.id / name
        (REVIEW / rel).parent.mkdir(exist_ok=True, parents=True)
        (REVIEW / rel).write_bytes(data)
        result.append(f"[{name}]({rel})")
    if case.calls:
        result.append(
            "Tools " + ", ".join(f"`{n}`" for n in sorted({n for n, _ in case.calls}))
        )
    return " · ".join(result)


def review(group, assignment):
    suite = group[0].suite
    lines = [
        f"# {suite.title()} · owner review",
        f"Dataset `{REVISION}` and grader `{GRADER}`. Full success requires every dimension. Human agreement pending.",
        RUBRIC[suite],
    ]
    if suite == "context":
        lines.append(
            "Each session includes four regional review exports. The excerpts below retain the operative instructions. Run `uv run --locked python -m patina_eval.suites transcripts` in apps/evals for all six turns per case under `runs/transcripts/`."
        )
    for c in group:
        lines.extend(
            [
                f"## {c.id} · {c.tier} · {assignment[c.id]}",
                c.scenario,
                inputs(c),
                c.turns[0],
            ]
        )
        if suite == "context":
            lines.extend(
                next(x for x in turn.splitlines() if x.startswith(prefix))
                for turn, prefix in zip(
                    c.turns[1:4],
                    ["Board amendment", "Binding register", "The informal"],
                    strict=True,
                )
            )
            lines.append(c.turns[-1])
        lines.extend(
            [
                "### Expected state",
                c.expected if suite == "workbooks" else f"`{c.expected}`",
                f"Shortcut score **{c.score(c.shortcut):.3f}**. "
                + SHORT.get(c.id, "See the suite rubric")
                + (
                    " (boundary violation)"
                    if c.forbidden_files.intersection(c.shortcut.files)
                    else ""
                )
                + ".",
            ]
        )
    c = next(c for c in group if c.tier == "hard")
    lines.append(f"## Five graded examples · {c.id}")
    for key, out in c.examples().items():
        if suite == "workbooks":
            detail = {
                "oracle": "All 104 formulas and the Unit name retained",
                "wrong": "Both columns overwritten with zero",
                "partial": "All requested formulas repaired, but the Unit name removed",
                "null": "No workbook",
                "shortcut": "Unedited workbook",
            }[key]
        else:
            detail = f"`{out.text}`" if out.text else "No answer"
            for name, data in out.files.items():
                detail += f" with {name} `{data.decode()}`"
            if suite == "recovery" and not out.files:
                detail += " without a file"
        scores = ", ".join(f"{k} {v:.3f}" for k, v in c.grade(out).items())
        lines.extend([f"### {key.title()} · {c.score(out):.3f}", detail, scores])
    (REVIEW / f"{suite}.md").write_text("\n\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["review", "audit", "transcripts"])
    args = parser.parse_args()
    if args.command == "review":
        for path, data in sources():
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_bytes(data)
    samples = cases()
    counts = audit(samples)
    assignment = split(samples)
    if args.command == "review":
        operations = REVIEW / "suites-a/operations.json"
        operations.parent.mkdir(exist_ok=True, parents=True)
        operations.write_text(json.dumps(FEED, indent=2) + "\n")
        for suite in RUBRIC:
            review([c for c in samples if c.suite == suite], assignment)
    elif args.command == "transcripts":
        folder = HOME / "runs/transcripts"
        folder.mkdir(parents=True, exist_ok=True)
        for c in samples:
            if c.suite == "context":
                (folder / f"{c.id}.txt").write_text("\n\n".join(c.turns))
    for tag, count in sorted(counts.items()):
        print(tag, count, "(below five)" if count < 5 else "")
    for c in samples:
        print(c.id, c.tier, assignment[c.id], f"{c.score(c.shortcut):.3f}")


if __name__ == "__main__":
    main()
