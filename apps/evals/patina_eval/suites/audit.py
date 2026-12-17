"""Validate actual reachable text and package only the closed archive for hosting."""

import csv
import html
import json
import re
from collections import Counter
from difflib import SequenceMatcher
from hashlib import sha256
from io import BytesIO
from itertools import combinations
from random import Random
from textwrap import wrap
from zipfile import ZipFile

from pypdf import PdfReader

from ..documents import scan_text
from .base import DATA, SUITES_B, Output, pdf, revision
from .mcp import INDEX, TOOLS, Archive, resource


def sources():
    for slug, title, body in INDEX:
        name = resource(slug)["uri"].split("/")[-1]
        if name.endswith(".pdf"):
            data = pdf(title, wrap(body, 90))
        else:
            data = f'<!doctype html><meta charset="utf-8"><h1>{html.escape(title)}</h1><p>{html.escape(body)}</p>'.encode()
        yield DATA / "research" / "sources" / name, data


def extract(name, data):
    if name.endswith(".pdf"):
        return "\n".join(page.extract_text() for page in PdfReader(BytesIO(data)).pages)
    if name.endswith(".xlsx"):
        with ZipFile(BytesIO(data)) as archive:
            return "\n".join(
                archive.read(k).decode()
                for k in archive.namelist()
                if k.endswith(".xml")
            )
    return data.decode()


def reachable():
    archive = Archive()
    yield json.dumps(TOOLS)
    yield archive.call("archive_search", {"query": ""})["content"][0]["text"]
    for slug, _, _ in INDEX:
        yield archive.call("archive_read", {"source": slug})["content"][0]["text"]
    for name in (
        "inventory",
        "inventory",
        "charges",
        "journal",
        "receivables",
        "releases",
    ):
        yield archive.call(name, {})["content"][0]["text"]
    for path, data in sources():
        if extract(path.name, path.read_bytes()) != extract(path.name, data):
            raise ValueError("stale archive " + path.name)
        yield extract(path.name, data)


def split(cases):
    rng = Random(16122026)
    result = {}
    # Preserve every reviewed A assignment when B joins the registry.
    for suite in sorted({c.suite for c in cases}, key=lambda s: (revision(s), s)):
        group = [c for c in cases if c.suite == suite]
        counts = Counter(t for c in group for t in c.tags)

        def imbalance(sample, counts=counts):
            part = Counter(t for c in sample for t in c.tags)
            return sum(abs(n - 2 * part[t]) for t, n in counts.items())

        candidates = list(combinations(group, len(group) // 2))
        best = min(map(imbalance, candidates))
        chosen = rng.choice([s for s in candidates if imbalance(s) == best])
        result.update({c.id: "holdout" if c in chosen else "dev" for c in group})
    return result


def normalize(text):
    return re.sub(r"""[\s"']""", "", text.casefold())


def audit(cases, extra=()):
    counts = Counter()
    seen = {}
    tools = "\n".join([*reachable(), *extra])
    scan_text(tools, ())
    # Only these statistical columns are admitted from the upstream source.
    raw = (DATA / "workbooks/population.csv").read_bytes()
    with (DATA / "workbooks/population.csv").open() as file:
        rows = list(csv.reader(file))
    if (
        rows[0] != ["iso", "year", "people"]
        or len(rows) != 365
        or any(
            not re.fullmatch(r"[A-Z]{3},20(1[789]|2[0-3]),[1-9]\d{3,8}", ",".join(r))
            for r in rows[1:]
        )
    ):
        raise ValueError("invalid statistics projection")
    if (
        sha256(raw).hexdigest()
        != "df5e7794eac58e9dcbb65a314073b60d4756a7e8669bf28984ba9e5e1ec85463"
    ):
        raise ValueError("unreviewed statistics")
    for case in cases:
        if not (
            case.id
            and case.source
            and case.scenario
            and case.direction
            and case.turns
            and all(case.turns)
            and case.expected
            and case.tier in {"standard", "hard", "expert"}
        ):
            raise ValueError("schema " + case.id)
        # Compare the instructions without letting shared quarterly exports dominate similarity.
        intent = normalize(case.turns[0])
        if case.id in seen or any(
            SequenceMatcher(None, intent, v, autojunk=False).ratio() >= 0.95
            for v in seen.values()
        ):
            raise ValueError("duplicate " + case.id)
        seen[case.id] = intent
        counts.update(case.tags)
        text = "\n".join(
            [
                *case.turns,
                case.reply,
                *case.messages,
                *(extract(k, v) for k, v in case.inputs.items()),
                *case.inputs,
            ]
        )
        # XML metadata contains long numeric identifiers. Inspect cell contents and names.
        visible = re.sub(r"<[^>]+>", " ", text)
        if case.suite == "workbooks":
            # Nine-digit population counts look like unformatted phone numbers.
            allowed = {r[2] for r in rows[1:]}
            visible = re.sub(
                r"\b[0-9]{9}\b",
                lambda m, allowed=allowed, case=case: (
                    "people"
                    if m.group() in allowed
                    or (
                        case.id == "revision"
                        and any(abs(int(m.group()) - int(v)) <= 99 for v in allowed)
                    )
                    else m.group()
                ),
                visible,
            )
        scan_text(visible, ())
        combined = normalize(text + "\n" + tools)
        if any(
            x in combined for x in ("oracle:", "expected_result", "grader_reference")
        ):
            raise ValueError("reference leakage " + case.id)
        if case.oracle.text and normalize(case.oracle.text) in combined:
            raise ValueError("reference leakage " + case.id)
        obj = case.oracle.parse()
        number = obj.get("value", obj.get("total"))
        if number is not None and re.search(
            rf"(?<!\w){number}(?!\w)", text + "\n" + tools
        ):
            raise ValueError("derived answer leaked " + case.id)
        if any(
            data in case.inputs.values() or normalize(extract(name, data)) in combined
            for name, data in case.oracle.files.items()
        ):
            raise ValueError("artifact leakage " + case.id)
        if (
            case.score(case.oracle) != 1
            or case.score(Output()) != 0
            or case.score(Output("I don't know")) != 0
            or case.score(case.wrong) >= 1
            or not 0 < case.score(case.partial) < 1
        ):
            raise ValueError("invalid grader controls " + case.id)
        if case.score(case.shortcut) >= 0.8:
            raise ValueError("shortcut too strong " + case.id)
    if {c.suite for c in cases} != {
        "context",
        "workbooks",
        "research",
        "recovery",
        *SUITES_B,
    } or any(
        {c.tier for c in cases if c.suite == s}
        != ({"hard", "expert"} if s == "repository" else {"standard", "hard", "expert"})
        for s in {c.suite for c in cases}
    ):
        raise ValueError("tier imbalance")
    return counts
