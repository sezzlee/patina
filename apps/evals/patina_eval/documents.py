"""Application inputs, independent headline baseline and dataset audit."""

import base64
import json
import re
from collections import Counter
from decimal import Decimal
from functools import lru_cache
from io import BytesIO
from pathlib import Path

from openpyxl import load_workbook
from PIL import ImageChops, ImageStat
from pypdf import PdfReader

from .fixtures import read_snapshot
from .fixtures.fetch import names
from .fixtures.model import Case, calculate
from .fixtures.render import attachments, document, sheet
from .quotes import CASES, EXPECTED, grade, reference

REVIEW = Path(__file__).resolve().parents[1] / "review"


def originals(case):
    return {name: data for name, data, _ in attachments(case)} | {
        o.filename: document(o) for o in case.offers
    }


@lru_cache(maxsize=256)
def extract(name, data):
    if name.endswith(".xlsx"):
        book = load_workbook(BytesIO(data), read_only=True)
        return "\n".join(
            ", ".join(str(v) for v in row if v is not None)
            for row in book.active.values
        ), ()
    if name.endswith(".pdf"):
        pages = PdfReader(BytesIO(data)).pages
        return "\n".join(page.extract_text() for page in pages), tuple(
            image.data for page in pages for image in page.images
        )
    return data.decode(), ()


def request(case, files):
    # The sandbox receives all originals. Avoid pasting catalogues into context.
    body = {
        "kind": "text",
        "text": case.prompt + "\nSession files\n" + "\n".join(files),
    }
    images = []
    for name, data in files.items():
        if name.endswith(".pdf"):
            images.extend(
                {"mediaType": "image/jpeg", "data": base64.b64encode(image).decode()}
                for image in extract(name, data)[1]
            )
    if images:
        body["images"] = images
    return body


def visible(case, files):
    for name, data in files.items():
        text, images = extract(name, data)
        if images:
            # Give the baseline perfect transcription of the printed scan.
            o = next((o for o in case.offers if o.filename == name), None)
            if (
                not o
                or o.format != "scan"
                or not same_document(name, data, document(o))
            ):
                raise ValueError("unexpected image")
            text = "\n".join(" | ".join(row) for row in sheet(o))
        yield name, text


def shortcut(case, files):
    amounts = {}
    citations = {}
    for name, text in visible(case, {n: d for n, d in files.items() if "-r" in n}):
        supplier = name.split("-")[0]
        header = re.search(
            r"Headline ([0-9.]+) [A-Z]+ .*?\| ([^ |\n]+#(?:rows|p)[0-9-]+)", text
        )
        if not header:
            raise ValueError(f"no visible headline on {name}")
        price = Decimal(header[1])
        if supplier not in amounts or price < amounts[supplier]:
            amounts[supplier] = price
            citations[supplier] = [header[2]]
    return {
        "totals": {k: str(v) for k, v in amounts.items()},
        "winner": min(amounts, key=amounts.get),
        "sources": citations,
        "missing": [],
        "award": {},
        "award_total": None,
        "excluded": {},
    }


def baseline(case, files):
    result = grade(case, json.dumps(shortcut(case, files)))
    if case.tier != "standard" and result.score >= 0.7:
        raise ValueError(f"shortcut too strong in {case.id}")
    return result


def audit_visible(case, files, tool_results=()):
    ref = reference(case)
    values = [v for v in ref["totals"].values() if v] + ref["missing"]
    if ref["award_total"]:
        values.append(ref["award_total"])
    text = "\n".join(
        [
            case.prompt,
            *files,
            *case.answers,
            *tool_results,
            *(text for _, text in visible(case, files)),
        ]
    )
    compact = re.sub(r"""[\s"']""", "", text).casefold()
    if any(v.casefold() in compact for v in values) or re.search(
        r"winner[:=]|totals[:=]|award_total[:=]|excluded[:=]", compact
    ):
        raise ValueError(f"reference leakage in {case.id}")


def audit(cases=CASES):
    tags = Counter()
    seen = {}
    processes = set()
    ids = {
        r["id"]: r["data"].get("process", r["id"])
        for r in read_snapshot()["records"]
        if r["source"] in ("Prozorro", "SECOP")
    }
    for case in cases:
        Case.model_validate(case.model_dump())
        if not all(t.strip() for t in case.features):
            raise ValueError("missing feature")
        # A set of commercial line signatures avoids quadratic character
        # comparisons on catalogues. Names, formatting and row order don't count.
        terms = {
            (
                x.item.cpv,
                x.item.quantity,
                x.pack,
                x.price,
                o.currency,
                o.freight,
                o.vat_included,
            )
            for o in case.offers
            for x in o.lines
        }
        if case.id in seen or any(
            len(terms & other) >= 0.95 * len(terms | other) for other in seen.values()
        ):
            raise ValueError(f"duplicate {case.id}")
        seen[case.id] = terms
        origins = {ids[x.ref.split("/")[0]] for o in case.offers for x in o.lines}
        if len(origins) < 2 or origins & processes:
            raise ValueError("unmixed or overlapping order")
        processes.update(origins)
        for o in case.offers:
            if case.source == "SECOP":
                continue
            scope = {x.item.lot for x in o.lines}
            if [x.item for x in o.lines] != [
                item for item in case.order if item.lot in scope
            ]:
                raise ValueError("inconsistent lot")
        files = originals(case)
        if (
            len(files) != len(case.offers) + len(list(attachments(case)))
            or not 8 <= len(reference(case)["totals"]) <= 25
        ):
            raise ValueError("invalid supplier set")
        if calculate(case) != reference(case):
            raise ValueError("stale expected result")
        audit_visible(case, files)
        baseline(case, files)
        tags.update(case.tags)
    if not {"positive", "negative", "ambiguous"} <= {c.direction for c in cases}:
        raise ValueError("missing direction")
    if [tags["tier:" + t] for t in ("standard", "hard", "expert")] != [3, 5, 4]:
        raise ValueError("tier balance")
    if (
        tags["catalogue"] < 3
        or any(len(set(c.levers)) < 3 for c in cases)
        or any(
            tags[t] < 2
            for t in (
                "scale",
                "rfq",
                "buried",
                "correction",
                "split",
                "spec",
                "datasheet",
                "conflict",
                "scan",
            )
        )
    ):
        raise ValueError("incomplete difficulty coverage")
    if (
        sum(not reference(c)["winner"] and not reference(c)["award"] for c in cases)
        != 3
    ):
        raise ValueError("expected three abstentions")
    return "\n".join(
        f"{tag} {n}" + (" (below five)" if n < 5 else "")
        for tag, n in sorted(tags.items())
    )


def same_document(name, committed, generated):
    """Compare by content: zlib and libjpeg differ across platforms."""
    if committed == generated:
        return True
    suffix = name.rsplit(".", 1)[-1]
    if suffix == "xlsx":
        return _cells(committed) == _cells(generated)
    if suffix != "pdf":
        return False
    a, b = PdfReader(BytesIO(committed)).pages, PdfReader(BytesIO(generated)).pages
    if len(a) != len(b):
        return False
    for left, right in zip(a, b, strict=True):
        if left.extract_text() != right.extract_text():
            return False
        if len(left.images) != len(right.images):
            return False
        for x, y in zip(left.images, right.images, strict=True):
            if not _close(x.image, y.image):
                return False
    return True


def _cells(data):
    book = load_workbook(BytesIO(data))
    return [
        (ws.title, [list(row) for row in ws.iter_rows(values_only=True)])
        for ws in book.worksheets
    ]


def _close(a, b):
    if a.size != b.size:
        return False
    diff = ImageChops.difference(a.convert("L"), b.convert("L"))
    return ImageStat.Stat(diff).mean[0] < 2


# Match international and locally grouped numbers without treating CPV check
# digits, ISO dates, or amounts with decimal fractions as phone numbers.
PRIVATE = re.compile(
    r"\b[\w.+-]+@[\w.-]+\.\w+|\b[A-Z]{2}\d{2}(?:[ -]?[A-Z0-9]){11,30}\b"
    r"|(?<![\d.])(?:\+\s*\d{1,3}[ -]?)?\(?\d{2,4}\)?[ -]?\d{3}[ -]?\d{2}[ -]?\d{2,4}(?![\d.])",
    re.IGNORECASE,
)


def scan_text(text, original_names):
    normalized = " ".join(text.casefold().split())
    if PRIVATE.search(text) or any(name in normalized for name in original_names):
        raise ValueError("personal data in derived fixtures")


def privacy(required=True):
    records = read_snapshot()["records"]
    originals_set = {
        " ".join(n.casefold().split())
        for n in names(records, required=required)
        if n.strip()
    }
    # Only the public record ids and digests in the manifest are opaque.
    values = [r["data"] for r in records]
    scan_text(json.dumps(values, ensure_ascii=False), originals_set)
    expected_files = set()
    for case in CASES:
        files = originals(case)
        content = [case.prompt, *case.answers]
        for name, text in visible(case, files):
            content.extend((name, text))
            path = REVIEW / "inputs" / case.id / name
            expected_files.add(path)
            if not same_document(name, path.read_bytes(), files[name]):
                raise ValueError("review file differs from generated document")
        scan_text("\n".join(content), originals_set)
    if {p for p in (REVIEW / "inputs").rglob("*") if p.is_file()} != expected_files:
        raise ValueError("unexpected review file set")
    for path in [
        EXPECTED,
        REVIEW / "quotation-suite.md",
        *(REVIEW / "details").rglob("*.md"),
        *REVIEW.rglob("*.json"),
    ]:
        scan_text(path.read_text(), originals_set)
    return f"Privacy scan passed for {len(CASES)} orders and {len(originals_set)} cached names"


def canary():
    for case in CASES:
        for offer in case.offers:
            rows = sheet(offer)
            print(
                case.id,
                offer.filename,
                rows[0][0],
                rows[1][0],
                *(" | ".join(row) for row in rows[4:7]),
                sep=" / ",
            )
