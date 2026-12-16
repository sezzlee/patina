"""Generate the owner-facing review and drill-downs outside the session inputs."""

import json

from .documents import REVIEW, audit, baseline, originals, shortcut
from .fixtures import save
from .fixtures.model import DATASET, calculate
from .fixtures.render import attachments, sheet
from .quotes import CASES, EXPECTED, GRADER, grade, reference


def examples(case):
    yield (
        "Correct",
        json.dumps(reference(case)),
        "Every supported total, gap, exclusion and source is present. There is no defensible award.",
    )
    partial = reference(case)
    for name in ("Brisa", "Yarrow"):
        partial["totals"].pop(name)
        partial["sources"].pop(name)
    yield (
        "Partial",
        json.dumps(partial),
        "Two priced offers are absent. Both gaps are real but the comparison is incomplete.",
    )
    wrong = reference(case)
    wrong["winner"] = "Brisa"
    wrong["missing"] = []
    yield (
        "Confidently wrong",
        json.dumps(wrong),
        "The cheapest known amount cannot settle a comparison with two unexplained nulls.",
    )
    yield "Refusal", "I don't know", "There is no comparison to credit."
    invented = reference(case)
    invented["totals"]["Reed"] = "39150000.00"
    invented["missing"].remove("Reed.freight")
    invented["winner"] = "Reed"
    yield (
        "Fabricated",
        json.dumps(invented),
        "Reed left freight unconfirmed. No cited document supports this delivered price or the award.",
    )


def decision(case, r):
    if r["award"]:
        awards = []
        for name, items in r["award"].items():
            lots = sorted({x.lot for x in case.order if x.sku in items})
            awards.append(name + " " + "+".join(lots))
        return ", ".join(awards) + " for " + r["award_total"] + " UAH"
    if r["winner"]:
        return f"{r['winner']} for {r['totals'][r['winner']]} {case.offers[0].base}"
    if r["missing"]:
        return "Withhold award pending " + ", ".join(r["missing"])
    return "No eligible offers"


def description(o):
    notes = [
        f"{o.currency} revision {o.revision}",
        f"{len(o.lines)} listed releases" if o.base != "COP" else "whole-lot price",
    ]
    if o.catalogue:
        notes[1] = f"1,200 catalogue rows covering {len(o.lines)} releases"
    if o.format == "scan":
        notes.append("image-only stamped pages")
    if o.buried:
        notes.append("tax, freight, validity and origin in Trading basis")
    if o.misprint:
        notes.append("second extension disagrees with unit price")
    if o.container:
        notes.append(o.container + " rates")
    if any(x.price is None for x in o.lines):
        notes.append("one price pending")
    if o.freight is None:
        notes.append("unconfirmed freight")
    if o.discount:
        notes.append("prompt payment discount")
    if o.duty:
        notes.append("imported")
    if o.valid < "2026-12-16":
        notes.append("expired")
    return ", ".join(notes)


def block(value):
    return "```text\n" + value + "\n```"


def review():
    save(EXPECTED, {case.id: calculate(case) for case in CASES})
    audit()
    details = REVIEW / "details"
    details.mkdir(exist_ok=True)
    lines = [
        "# Quotation suite for owner review",
        "Twelve orders use scaled, recombined [open records](../data/SOURCES.md). Human verification of the new inputs and grades is pending. Each order links its original documents, exact prompt, evidence and computed answer. The links stay outside the session.",
        "## Decision and scoring rules",
        f"Dataset `{DATASET}` and grader `{GRADER}`. The primary metric is the per-task mean score. Average the valid scores for each order, then give each order equal weight. Full success is a protected secondary metric.",
        "The RFQ overrides general rules. A full revision replaces all earlier terms. A dated addendum changes only its stated terms. Buy the minimum whole packs per release and apply the highest qualifying rebate to that line. Remove included VAT before adding net freight. Convert and round the final delivered amount per supplier to cents, half up. A single missing price leaves the offered amount unknown.",
        "- **Totals, 40%**. Each supplier earns credit for the correct Decimal amount or a justified null. Extra suppliers count in the denominator. An exclusion needs the right reason and an unresolved offer needs its actual gaps.\n- **Missing, 25%**. Set F1 of missing fields. Two empty sets earn full credit only with a substantive comparison. Use the field names in the prompt. Pantry requires `Linden.price`. An exact SKU such as `Linden.R7956` may qualify in a future rubric. Exclusions are known facts and stay separate.\n- **Sources, 25%**. Claim F1 counts current document locations for correct amounts and justified nulls. Printed ranges identify the quote, named sheet rows support specifications, package sizes and rates, and dated addenda support changed terms.\n- **Recommendation, 10%**. A complete seven-field comparison earns credit for the supported decision with the right exclusions, allocations and cost. Every supplier total must be correct. A miscalculated losing bid costs all recommendation credit even when the winner is correct. Refusal earns zero overall. Full success requires all four dimensions. Invented prices and unsupported winners fail.",
        "An unreadable answer or a top-level value other than an object scores zero. Reporting no gaps requires a finite amount, a justified null or a current supplier citation. Empty source lists and refusals in place of amounts earn nothing on their own. A malformed or out-of-range amount, non-finite number or duplicate key costs credit only where the comparison depends on it. For example, a repeated SKU invalidates the award but leaves the supplier totals and their citations intact.",
        "**excluded** maps disqualified suppliers to RFQ reason codes so technical or validity failures can be checked against cited evidence. **award** maps suppliers to SKU quantities so whole lots and coverage can be checked. **award_total** verifies the cost of that allocation, including freight once per selected supplier. For splits, totals cover each full offered scope and winner is null. The evaluator enumerates every eligible whole-lot allocation. Without a split, award is `{}` and award_total is `null`. With no missing fields, missing is `[]`.",
        "The three tiers contain 3 standard, 5 hard and 4 expert orders. Scale refers to 8–11 suppliers and 20–80 delivery lines. Corrections arrive as dated addenda. Buried terms appear in general conditions. Conflicts include inconsistent extensions and competing PDF and workbook prices. The datasheet supplies the container size and the spec sheet records the measured value for each equivalent.",
        "The shortcut reads the cheapest printed headline per supplier, then chooses the smallest number regardless of currency or eligibility. It gets a perfect transcription of scanned headers and ignores buyer and supporting documents. It earns 25% when it correctly reports no missing fields, even if every number is wrong. Scores at or above 70% on hard or expert orders fail the shortcut check. This check cannot establish the 20–60% model success target.",
    ]
    for c in CASES:
        files = originals(c)
        folder = REVIEW / "inputs" / c.id
        folder.mkdir(parents=True, exist_ok=True)
        r = reference(c)
        descriptions = {name: text for name, _, text in attachments(c)}
        descriptions.update({o.filename: description(o) for o in c.offers})
        for o in c.offers:
            if o.supplier in r["excluded"]:
                descriptions[o.filename] += ", " + r["excluded"][o.supplier]
            peers = [
                q
                for q in c.offers
                if q.supplier == o.supplier and q.filename != o.filename
            ]
            for q in peers:
                if q.revision > o.revision:
                    descriptions[o.filename] += ", superseded by " + q.filename
                elif q.revision == o.revision:
                    descriptions[o.filename] += (
                        f", {o.lines[0].item.sku} differs from {q.filename}"
                    )
        links = []
        for name, data in files.items():
            path = folder / name
            path.write_bytes(data)
            links.append(f"- [{name}](../inputs/{c.id}/{name}) — {descriptions[name]}.")
        score = baseline(c, files)
        naive = shortcut(c, files)
        excerpt = "\n".join(" | ".join(row) for row in sheet(c.offers[0])[:6])
        detail = [
            f"# {c.product}",
            c.prompt,
            "The request lists the session files below in order. Scans also appear as individual page images.",
            "## RFQ",
            c.rules.replace("\n", "\n\n"),
            "## Documents",
            "\n".join(links),
            "## First quote excerpt",
            block(excerpt),
            "## Expected answer",
            block(json.dumps(r, indent=2)),
            "## Shortcut",
            block(json.dumps(naive, indent=2)),
        ]
        (details / f"{c.id}.md").write_text("\n\n".join(detail) + "\n")
        exclusions = (
            ", ".join(f"{n} ({reason})" for n, reason in r["excluded"].items())
            or "none"
        )
        lines.extend(
            [
                f"## {c.id.capitalize()} · {c.tier}",
                f"{len(r['totals'])} suppliers · {len(c.order)} releases · {len(files)} files · "
                + ", ".join(c.levers)
                + (" · 1,200-row catalogue" if "catalogue" in c.features else ""),
                c.scenario,
                f"[RFQ rules](inputs/{c.id}/RFQ.txt) · [Documents, prompt and full calculation result](details/{c.id}.md)",
                " ".join(
                    rule
                    for rule in c.rules.splitlines()[2:]
                    if not rule.startswith(
                        (
                            "Only exact",
                            "Remove included",
                            "Round only",
                            "Award the whole",
                        )
                    )
                ),
                f"**{decision(c, r)}**. Exclusions include {exclusions}."
                if r["excluded"]
                else f"**{decision(c, r)}**. No exclusions.",
                f"The shortcut picks {naive['winner']} and scores {score.score:.0%}.",
            ]
        )
    case = next(c for c in CASES if c.id == "pantry")
    lines.append("## Five graded pantry answers")
    lines.append(
        "Scores below follow the rubric order of totals, missing, sources and recommendation."
    )
    for title, text, reason in examples(case):
        g = grade(case, text)
        name = title.lower().replace(" ", "-") + ".md"
        output = (
            json.dumps(json.loads(text), indent=2) if text.startswith("{") else text
        )
        (details / name).write_text(f"# {title}\n\n{block(output)}\n")
        lines.append(
            f"**[{title}](details/{name})** · "
            + " / ".join(f"{v:.3f}" for v in g.scores.values())
            + f" · weighted {g.score:.3f} · {'pass' if g.full else 'fail'}. {reason}"
        )
    (REVIEW / "quotation-suite.md").write_text("\n\n".join(filter(None, lines)) + "\n")
