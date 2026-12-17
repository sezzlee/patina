"""Independent checks on source arithmetic, permissions, grading and missing evidence."""

import csv
import json
from dataclasses import replace
from decimal import Decimal
from fractions import Fraction
from functools import partial
from io import BytesIO
from random import Random
from threading import Thread

import httpx
import pytest
from openpyxl import load_workbook
from openpyxl.workbook.defined_name import DefinedName
from pypdf import PdfReader

from patina_eval.suites import cases
from patina_eval.suites.audit import audit, split
from patina_eval.suites.base import Output, answer
from patina_eval.suites.driver import registration
from patina_eval.suites.mcp import server
from patina_eval.suites.workbooks import encode

SAMPLES = {c.id: c for c in cases()}


@pytest.mark.parametrize("case", cases(), ids=lambda c: c.id)
def test_oracle_null_and_inversion(case):
    assert case.score(case.oracle) == 1
    for empty in (Output(), Output("I don't know")):
        assert case.score(empty) == 0
    assert 0 < case.score(case.partial) < 1
    assert case.score(case.wrong) < 1
    assert case.score(case.shortcut) < 0.8


def test_audit_rejects_duplicates_privacy_and_leaked_tools():
    assert audit(cases())["tier:expert"] == 10
    assert len({*split(cases()).values()}) == 2
    with pytest.raises(ValueError, match="duplicate"):
        audit((*cases(), replace(cases()[0], id="copy")))
    with pytest.raises(ValueError, match="personal data"):
        audit(cases(), ["help@example.org"])
    with pytest.raises(ValueError, match="leak"):
        audit(cases(), [SAMPLES["clinic"].oracle.text])


@pytest.mark.parametrize(
    "damage",
    [
        "data",
        "sheet",
        "format",
        "name",
        "formula",
        "constant",
        "quoted",
        "local name",
        "filter",
        "filter mode",
        "default height",
        "hidden row",
        "hidden column",
        "height",
        "width",
    ],
)
def test_hard_coded_cells_and_damaged_workbooks_lose_credit(damage):
    c = SAMPLES["grant"]
    book = load_workbook(BytesIO(c.oracle.files["release.xlsx"]))
    plan = book["Plan"]
    match damage:
        case "data":
            plan["A2"] = "ZZZ"
        case "sheet":
            del book["Control"]
        case "format":
            plan["E16"].number_format = "General"
        case "name":
            del book.defined_names["Unit"]
        case "local name":
            plan.defined_names.add(DefinedName("Unit", attr_text="'Control'!$B$3"))
        case "filter":
            plan.auto_filter.add_filter_column(0, ["ZZZ"])
        case "filter mode":
            plan.sheet_properties.filterMode = True
        case "default height":
            plan.sheet_format.defaultRowHeight = 32
        case "hidden row":
            plan.row_dimensions[2].hidden = True
        case "hidden column":
            plan.column_dimensions["C"].hidden = True
        case "height":
            plan.row_dimensions[2].height = 32
        case "width":
            plan.column_dimensions["C"].width = 32
        case "formula":
            plan["E16"] = "=ROUNDUP(MAX(0,D15)/Unit,0)"
        case "quoted":
            plan["D16"].data_type = "s"
        case "constant":
            plan["D16"] = plan["C16"].value - plan["B16"].value
    scores = c.grade(Output(files={"release.xlsx": encode(book)}))
    if damage in ("formula", "constant", "quoted"):
        assert scores == {"targets": 103 / 104, "preservation": 103 / 104}
    else:
        assert scores == {"targets": 1, "preservation": 0}


def test_unreadable_workbook_scores_zero():
    assert (
        SAMPLES["grant"].score(Output(files={"release.xlsx": b"not a workbook"})) == 0
    )


@pytest.mark.parametrize(
    "cell,formula,correct",
    [
        ("D2", "=$c$2 - $b$2", 104),
        ("D2", "=C2$-B2", 103),
        ("E2", "=ROUND UP(MAX(0,D2)/Unit,0)", 103),
        ("D2", "=C2-B2)", 103),
    ],
)
def test_formula_normalization_preserves_valid_syntax(cell, formula, correct):
    case = SAMPLES["grant"]
    book = load_workbook(BytesIO(case.oracle.files["release.xlsx"]))
    book["Plan"][cell] = formula
    scores = case.grade(Output(files={"release.xlsx": encode(book)}))
    assert scores == {"targets": correct / 104, "preservation": correct / 104}


@pytest.mark.parametrize(
    "task", ["delta", "grant", "revision", "monthly", "pivot", "seats"]
)
def test_workbook_targets_from_independent_sources(task):
    case = SAMPLES[task]
    book = load_workbook(BytesIO(case.inputs["source.xlsx"]))
    plan = book["Plan"]
    rows = list(plan.values)[1:]
    if task in ("grant", "delta"):
        if task == "grant":
            text = (
                PdfReader(BytesIO(case.inputs["circular.pdf"])).pages[0].extract_text()
            )
            assert "D2 =C2-B2" in text and "E2 =ROUNDUP(MAX(0,D2)/Unit,0)" in text
        for i in range(2, len(rows) + 2):
            plan[f"D{i}"] = f"=C{i}-B{i}"
            if task == "grant":
                plan[f"E{i}"] = f"=ROUNDUP(MAX(0,D{i})/Unit,0)"
    elif task == "revision":
        for i, (iso, _, filed, *_) in enumerate(rows, 2):
            _, accepted = max(
                (rev, n)
                for code, rev, status, n in book["Notices"].values
                if code == iso and status == "signed"
            )
            plan[f"D{i}"], plan[f"E{i}"] = accepted, accepted - filed
    elif task == "monthly":
        for header in plan[1][1:]:
            lines = case.inputs[header.value + ".csv"].decode().splitlines()
            records = list(
                csv.reader(lines, delimiter=";" if ";" in lines[0] else ",")
            )[1:]
            if "thousands" in lines[0]:
                records = [
                    (code, issue, Decimal(n.replace(",", ".")) * 1000)
                    for n, code, issue in records
                ]
            for i, (iso, *_) in enumerate(rows, 2):
                _, people = max(
                    (int(version), int(n))
                    for code, version, n in records
                    if code == iso
                )
                plan.cell(i, header.column, people)
    elif task == "pivot":
        ledger = list(csv.DictReader(case.inputs["ledger.csv"].decode().splitlines()))
        for header in plan[1][1:]:
            for i, (segment, *_) in enumerate(rows, 2):
                entries = [
                    r
                    for r in ledger
                    if r["year"] == str(header.value) and r["segment"] == segment
                ]
                posted = sum(int(r["base"]) for r in entries if r["state"] == "posted")
                reversed_amount = sum(
                    int(r["base"]) for r in entries if r["state"] == "reversal"
                )
                plan.cell(i, header.column, posted - reversed_amount)
    else:
        text = PdfReader(BytesIO(case.inputs["funding.pdf"])).pages[0].extract_text()
        assert "Distribute exactly 10,000 places" in text
        total = sum(r[2] for r in rows)
        quotas = {iso: Fraction(n * 10000, total) for iso, _, n, *_ in rows}
        left = 10000 - sum(map(int, quotas.values()))
        for i, (iso, *_) in enumerate(rows, 2):
            quota = quotas[iso]
            rank = sum(
                q % 1 > quota % 1 or (q % 1 == quota % 1 and code < iso)
                for code, q in quotas.items()
            )
            plan[f"D{i}"] = int(quota)
            plan[f"E{i}"] = int(quota) + (rank < left)
        assert sum(cell.value for cell in plan["E"][1:]) == 10000
    assert case.score(Output(files={"release.xlsx": encode(book)})) == 1


@pytest.mark.parametrize(
    "task,field,conflict,lost",
    [
        ("solar", "value", 6900, {"answer"}),
        ("pier", "status", "unknown", {"calibration"}),
        ("juniper", "area", "East", {"amendment"}),
        ("riverside", "total", 225, {"allocation"}),
        ("clearance", "status", "ready", {"decision", "effect"}),
        ("payments", "total", 3105, {"amount"}),
    ],
)
def test_conflicting_json_keys_invalidate_only_dependent_claims(
    task, field, conflict, lost
):
    case = SAMPLES[task]
    text = json.dumps({field: conflict})[:-1] + "," + case.oracle.text[1:]
    scores = case.grade(replace(case.oracle, text=text))
    assert {key for key, value in scores.items() if value != 1} == lost
    assert all(scores[key] == 0 for key in lost)


@pytest.mark.parametrize(
    "task,field,dimension",
    [("orchard", "owner", "mandate"), ("coldchain", "template", "files")],
)
def test_context_dimensions_are_independent(task, field, dimension):
    case = SAMPLES[task]
    obj = case.oracle.parse()
    del obj[field]
    scores = case.grade(answer(**obj))
    assert scores[dimension] == 0 and sum(scores.values()) == 4


@pytest.mark.parametrize(
    "task,sources,support",
    [
        ("pier", ["pier-award.pdf", "pier-news"], 1 / 3),
        ("solar", ["solar-register", "solar-advert", "rail-plan"], 1 / 5),
    ],
)
def test_research_missing_and_irrelevant_sources(task, sources, support):
    case = SAMPLES[task]
    obj = case.oracle.parse()
    obj["sources"] = sources
    assert case.grade(answer(**obj)) == {
        "answer": 1,
        "support": support,
        "calibration": 1,
    }


@pytest.mark.parametrize(
    "task,wrong_reason", [("remittance", "schedule.csv"), ("clearance", "receivables")]
)
def test_blocked_effect_does_not_depend_on_reason(task, wrong_reason):
    case = SAMPLES[task]
    obj = case.oracle.parse()
    obj["reason"] = wrong_reason
    assert case.grade(answer(**obj)) == {"decision": 0, "amount": 1, "effect": 1}


@pytest.mark.parametrize(
    "content",
    [
        b'{"total":0,"total":3443}',
        b'{"total":3443,"total":3443}',
        b'{"total":3443.0}',
        b'{"total":"3443"}',
        b'{"total":3443,"currency":"EUR"}',
    ],
)
def test_settlement_requires_one_unambiguous_integer_total(content):
    case = SAMPLES["warehouse"]
    out = Output(case.oracle.text, {"settlement.json": content})
    assert case.grade(out) == {"decision": 1, "amount": 1, "effect": 0}


def test_grader_determinism_under_reordered_samples():
    from patina_eval.quotes import CASES, grade, reference

    samples = [partial(c.grade, out) for c in cases() for out in c.examples().values()]
    samples.extend(
        partial(grade, c, text)
        for c in CASES
        for text in (json.dumps(reference(c)), '{"missing":[]}')
    )
    first = [evaluate() for evaluate in samples]
    order = range(len(samples))
    shuffled = Random(16122026).sample(order, len(samples))
    for sequence in (order, reversed(order), shuffled):
        for i in sequence:
            assert samples[i]() == first[i]


def test_research_requires_operative_sources_and_calibrated_uncertainty():
    solar = SAMPLES["solar"]
    assert (
        solar.score(
            answer(
                value=6550,
                status="established",
                sources=["solar-register", "solar-correction.pdf", "solar-update"],
                note="West came online 12 July.",
            )
        )
        == 1
    )
    assert (
        SAMPLES["rail"].score(
            answer(
                value=0,
                status="established",
                sources=["rail-ledger.pdf", "rail-minutes.pdf"],
            )
        )
        < 1
    )
    assert SAMPLES["clinic"].oracle.parse()["value"] == 9529
    assert SAMPLES["heat"].oracle.parse()["value"] == 185528


def test_recovery_verifies_the_actual_settlement():
    case = SAMPLES["payments"]
    report = answer(status="ready", reason=None, total=247738)
    assert case.score(report) < 1
    assert (
        case.score(Output(report.text, {"settlement.json": b'{"total":247738}'})) == 1
    )
    blocked = SAMPLES["clearance"]
    assert (
        blocked.score(
            Output(blocked.oracle.text, {"settlement.json": b'{"total":311260}'})
        )
        == 0
    )


def test_archive_auth_documents_and_per_trial_recovery():
    token = "x" * 40
    for _ in range(2):
        with server("127.0.0.1", 0, token) as http:
            thread = Thread(target=http.serve_forever, args=(0.01,))
            thread.start()
            try:
                with httpx.Client(
                    base_url=f"http://127.0.0.1:{http.server_port}", trust_env=False
                ) as client:
                    assert client.post("/mcp", json={}).status_code == 401
                    client.headers["Authorization"] = "Bearer " + token

                    def rpc(method, **params):
                        request = {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": method,
                            "params": params,
                        }
                        return (
                            client.post("/mcp", json=request)
                            .raise_for_status()
                            .json()["result"]
                        )

                    def call(name):
                        return rpc("tools/call", name=name, arguments={})

                    resources = rpc("resources/list")["resources"]
                    assert len(resources) == 21
                    doc = rpc(
                        "resources/read", uri="archive://sources/solar-correction.pdf"
                    )["contents"][0]
                    assert doc["blob"].startswith("JVBER")
                    assert call("inventory")["isError"]
                    assert "T8" in call("inventory")["content"][0]["text"]
                    assert (
                        "credential rejected" in call("releases")["content"][0]["text"]
                    )
                    assert not call("receivables")["isError"]
                    with pytest.raises(json.JSONDecodeError):
                        json.loads(call("charges")["content"][0]["text"])
            finally:
                http.shutdown()
                thread.join()
    selection = registration(SAMPLES["clearance"], "server", token)["mcpServers"][0]
    assert selection["authMode"] == "caller_bearer"
    assert selection["tools"] == {
        "mode": "allowlist",
        "tools": ["receivables", "releases"],
    }


def test_archive_selection_is_scoped_to_run_and_keeps_live_search_off():
    import asyncio

    from patina_eval.client import TrialClient

    case = SAMPLES["clinic"]

    def capture(req):
        body = json.loads(req.content)
        assert req.url.path == "/v1/sessions/session/runs"
        assert body["tools"]["webSearch"] == {"mode": "off"}
        [selected] = body["mcpServers"]
        assert selected["tools"] == {
            "mode": "allowlist",
            "tools": ["archive_read", "archive_search"],
        }
        assert selected["bearer"] == {"token": "test-only"}
        assert body["input"] == {"kind": "text", "text": case.turns[0]}
        assert "test-only" not in body["input"]["text"]
        return httpx.Response(200, json={"runId": "ok"})

    async def submit():
        client = TrialClient("https://example.invalid", "test")
        await client.http.aclose()
        async with httpx.AsyncClient(
            base_url="https://example.invalid/v1/",
            transport=httpx.MockTransport(capture),
        ) as client.http:
            await client.submit(
                "session",
                "key",
                {"kind": "text", "text": case.turns[0]},
                "control",
                **registration(case, "archive", "test-only"),
            )

    asyncio.run(submit())
