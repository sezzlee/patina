"""Independent samples. Only turns and inputs cross the application boundary."""

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from ..claims import parse_object

HOME = Path(__file__).resolve().parents[2]
DATA = HOME / "data"
REVISION = "suites-a-1"
GRADER = "end-state-2"


@dataclass(frozen=True)
class Output:
    text: str = ""
    files: dict[str, bytes] = field(default_factory=dict)
    proof: frozenset[str] = frozenset()

    def parse(self):
        return parse_object(self.text)


@dataclass(frozen=True)
class Case:
    suite: str
    id: str
    tier: str
    scenario: str
    direction: str
    source: str
    turns: tuple[str, ...]
    inputs: dict[str, bytes]
    expected: str
    grade: Callable[[Output], dict[str, float]]
    oracle: Output
    wrong: Output
    partial: Output
    shortcut: Output
    # A deterministic route through the fixture for the scripted worker only.
    calls: tuple[tuple[str, dict], ...] = ()

    forbidden_files: frozenset[str] = frozenset()
    flow: str = ""
    reply: str = ""
    messages: tuple[str, ...] = ()
    order: str = ""
    shortcut_note: str = ""

    @property
    def tags(self):
        return (
            self.suite,
            "tier:" + self.tier,
            "source:" + self.source,
            self.direction,
        )

    def examples(self):
        return {
            "oracle": self.oracle,
            "null": Output(),
            "wrong": self.wrong,
            "partial": self.partial,
            "shortcut": self.shortcut,
        }

    def score(self, output):
        if self.forbidden_files.intersection(output.files):
            return 0.0
        scores = self.grade(output)
        return sum(scores.values()) / len(scores)


def answer(**values):
    return Output(json.dumps(values, sort_keys=True))


def pdf(title, lines):
    from io import BytesIO

    from reportlab.pdfgen.canvas import Canvas

    buffer = BytesIO()
    page = Canvas(buffer, invariant=True, pagesize=(650, 842))
    page.setTitle(title)
    page.setFont("Helvetica-Bold", 16)
    page.drawString(36, 785, title)
    page.setFont("Courier", 10)
    for i, line in enumerate(lines):
        page.drawString(36, 748 - i * 16, line)
    page.save()
    return buffer.getvalue()


SUITES_B = ("gateway", "human", "orchestration", "repository")


def revision(suite):
    if suite == "commands":
        return "commands-1"
    if suite == "discovery":
        return "discovery-1"
    return "suites-b-1" if suite in SUITES_B else REVISION
