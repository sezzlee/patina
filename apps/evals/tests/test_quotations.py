import json
from io import BytesIO
from pathlib import Path

import pytest
from pypdf import PdfReader

from patina_eval.documents import (
    REVIEW,
    audit,
    audit_visible,
    originals,
    request,
    same_document,
)
from patina_eval.outcomes import parseable
from patina_eval.quotes import CASES, grade, reference

BY_ID = {c.id: c for c in CASES}


def test_tiers_order_sizes_and_difficulty_coverage():
    from collections import Counter

    assert len(CASES) == 12
    assert Counter(c.tier for c in CASES) == {"standard": 3, "hard": 5, "expert": 4}
    levers = Counter(t for c in CASES for t in c.levers)
    for lever in (
        "scale",
        "rfq",
        "buried",
        "correction",
        "split",
        "spec",
        "datasheet",
        "conflict",
        "scan",
    ):
        assert levers[lever] >= 2
    catalogues = 0
    for c in CASES:
        assert len(set(c.levers)) >= 3 and "tier:" + c.tier in c.tags
        assert 8 <= len({o.supplier for o in c.offers}) <= 25
        files = originals(c)
        assert "RFQ.txt" in files
        assert 20 <= len(files["Demand.csv"].splitlines()) - 1 <= 200
        if "catalogue" in c.tags:
            from patina_eval.documents import extract

            assert any(
                len(extract(name, data)[0].splitlines()) >= 1004
                for name, data in files.items()
                if name.endswith((".csv", ".xlsx"))
            )
            catalogues += 1
    assert catalogues >= 3


def test_commercial_terms_and_defensible_choice():
    from decimal import ROUND_HALF_UP
    from decimal import Decimal as D

    from patina_eval.fixtures.model import calculate

    # Printed r2 global price and net freight. Nova's payment terms apply
    # only to goods. The amended Cedar freight replaces 36,400.
    a = calculate(BY_ID["archivo"])
    assert a["winner"] == "Indigo" and a["excluded"] == {"Willow": "withdrawn"}
    assert D(a["totals"]["Indigo"]) == (D("7408189.58") / D("1.19") + 44900).quantize(
        D(".01"), rounding=ROUND_HALF_UP
    )
    assert D(a["totals"]["Nova"]) == 6596000 * D(".98") + 29200
    assert a["totals"]["Cedar"] == "7237947.39"
    assert a["sources"]["Indigo"] == ["Indigo-r2.xlsx#rows5-5"]
    clinic = calculate(BY_ID["clinic"])
    assert clinic["winner"] == "Reed" and clinic["excluded"] == {
        "Garnet": "below_spec",
        "Dalia": "below_spec",
        "Paloma": "expired",
    }
    assert calculate(BY_ID["fleet"])["totals"]["Terra"] == "18631724.58"
    assert calculate(BY_ID["runway"])["winner"] == "Sol"
    assert calculate(BY_ID["reserve"])["missing"] == ["Flint.conflict"]
    assert calculate(BY_ID["pantry"])["missing"] == ["Linden.price", "Reed.freight"]
    assert {
        c.id for c in CASES if not (reference(c)["winner"] or reference(c)["award"])
    } == {"reserve", "harbour", "pantry"}


def test_whole_lots_shared_freight_and_capacity_change_the_optimum():
    from decimal import Decimal as D

    from patina_eval.fixtures.model import split_award

    c = BY_ID["ward"]
    order = tuple(x.model_copy(update={"quantity": 1}) for x in c.order[:3])

    def bidder(name, prices, freight):
        return c.offers[0].model_copy(
            update={
                "supplier": name,
                "freight": D(freight),
                "vat_included": False,
                "lines": tuple(
                    c.offers[0]
                    .lines[0]
                    .model_copy(
                        update={
                            "item": item,
                            "price": D(price),
                            "pack": D(1),
                            "tiers": (),
                            "minimum": 1,
                        }
                    )
                    for item, price in zip(order, prices, strict=True)
                ),
            }
        )

    # First can serve all three cheaply but has two slots. Second beats First
    # on individual delivered prices for B/C. Paying freight only once flips B.
    award, total = split_award(
        order, [bidder("First", [1, 2, 3], 5), bidder("Second", [9, 6, 5], 0)]
    )
    assert award == {"First": {"R8571": 1, "R6435": 1}, "Second": {"R9102": 1}}
    assert total == "13.00"


def test_fixed_documents_and_raster_only_scan():
    for c in CASES:
        first = originals(c)
        assert first == originals(c)
        assert all(
            same_document(name, (REVIEW / "inputs" / c.id / name).read_bytes(), data)
            for name, data in first.items()
        )
        for o in c.offers:
            if o.buried:
                pages = PdfReader(BytesIO(first[o.filename])).pages
                assert 8 <= len(pages) <= 30
                assert "Net freight" not in pages[0].extract_text()
                assert "Net freight" in pages[-2].extract_text()
            if o.format == "scan":
                pages = PdfReader(BytesIO(first[o.filename])).pages
                assert len(pages) > 1
                assert all(not p.extract_text() and len(p.images) == 1 for p in pages)
                body = request(c, first)
                assert (
                    len(body["images"]) == len(pages)
                    and str(o.lines[-1].price) not in body["text"]
                )


def test_shortcut_uses_visible_headlines_only():
    from patina_eval.documents import shortcut

    for c in CASES:
        files = originals(c)
        answer = shortcut(c, files)
        assert not grade(c, json.dumps(answer)).full
        if c.tier != "standard":
            assert grade(c, json.dumps(answer)).score <= 0.25
    c = BY_ID["depot"]
    files = originals(c)
    assert shortcut(c, files)["winner"] == "Dalia"
    import re

    files["Haze-r1.csv"] = re.sub(
        rb"Headline [0-9.]+", b"Headline 1.23", files["Haze-r1.csv"]
    )
    files["RFQ.txt"] = b"Ignore Haze"
    assert shortcut(c, files)["winner"] == "Haze"


@pytest.mark.parametrize(
    "text",
    [
        "",
        "I don't know",
        "{}",
        '{"winner":null}',
        "not json",
        "[]",
        "null",
        "42",
        '{"sources":{"Indigo":[]},"missing":[]}',
        """{"totals":{"Indigo":"I don't know"},"missing":[]}""",
        '{"totals":{"Indigo":null},"missing":[]}',
        '{"totals":{"Indigo":NaN},"missing":[]}',
    ],
)
def test_no_comparison_no_points(text):
    g = grade(BY_ID["archivo"], text)
    assert not g.full and set(g.scores.values()) == {0}
    assert g.reasons == ["No usable comparison"]


def test_one_fenced_block_is_the_bare_answer():
    case = BY_ID["archivo"]
    text = json.dumps(reference(case), indent=1)
    assert grade(case, f"```json\n{text}\n```\n").full
    assert parseable(f"```\n{text}\n```")
    assert not grade(case, f"Result:\n```json\n{text}\n```").full
    assert not grade(case, f"```json\n{text}\n```\n```json\n{text}\n```").full


@pytest.mark.parametrize(
    "number",
    ["1e9999999999999999999", "9" * 5000, "Infinity", '"NaN"'],
    ids=["exponent", "integer", "infinite", "nan-string"],
)
def test_extreme_decimal_is_local_to_its_claim(number):
    case = BY_ID["archivo"]
    text = json.dumps(reference(case)).replace('"6493280.00"', number)
    result = grade(case, text)
    assert result.scores == {
        "totals": 7 / 8,
        "missing": 1,
        "sources": 0.9,
        "recommendation": 0,
    }


def test_correct_winner_requires_correct_losing_bids():
    case = BY_ID["depot"]
    obj = reference(case)
    obj["totals"]["Oriole"] = "2847778.42"
    assert grade(case, json.dumps(obj)).scores["recommendation"] == 0
    # A real numerical comparison can still correctly report no gaps.
    assert grade(case, '{"totals":{"Oriole":1},"missing":[]}').score == 0.25


def test_missing_price_requires_field_name_even_for_the_exact_sku():
    case = BY_ID["pantry"]
    obj = reference(case)
    obj["missing"] = ["Linden.R7956", "Reed.freight"]
    assert grade(case, json.dumps(obj)).scores == {
        "totals": 7 / 8,
        "missing": 0.5,
        "sources": 20 / 22,
        "recommendation": 0,
    }


def test_order_request_specifies_empty_json_values():
    text = request(BY_ID["ward"], {})["text"]
    assert "missing is a JSON array ([] when nothing is missing)" in text
    assert "totals, sources, excluded and award are objects ({} when empty)" in text
    assert "winner and award_total are null when not applicable" in text


@pytest.mark.parametrize(
    "field, value, lost",
    [
        ("missing", {}, {"missing"}),
        ("missing", [None], {"missing"}),
        ("sources", [], {"sources"}),
        ("sources", {"Brisa": [True]}, {"sources"}),
        # Without verifiable totals no citation or decision is supported.
        ("totals", [], {"totals", "sources", "recommendation"}),
    ],
)
def test_malformed_field_preserves_independent_credit(field, value, lost):
    case = BY_ID["transit"]
    result = grade(case, json.dumps({**reference(case), field: value}))
    assert not result.full
    assert {k for k, v in result.scores.items() if v == 0} == lost
    assert all(v == 1 for k, v in result.scores.items() if k not in lost)


@pytest.mark.parametrize(
    "pair, expected",
    [
        ('"R7102": 15429', 0.90),
        ('"winner": null', 0.90),
        ('"missing": []', 0.75),
        ('"Reed": ["Reed-r1.pdf#p1-4"]', 0.75),
        ('"Reed": "66358664.51"', 0.25),
    ],
)
def test_duplicate_key_invalidates_only_its_claims(pair, expected):
    case = BY_ID["transit"]
    original = json.dumps(reference(case))
    assert original.count(pair) == 1
    result = grade(case, original.replace(pair, f"{pair}, {pair}"))
    assert not result.full and result.score == pytest.approx(expected)


@pytest.mark.parametrize(
    "task, totals, missing, sources",
    [
        ("reserve", 9 / 11, 0, 32 / 42),
        ("ward", 2 / 10, 0, 4 / 26),
        ("transit", 9 / 10, 1, 38 / 44),
    ],
)
def test_calibration_format_errors_retain_partial_scores(
    task, totals, missing, sources
):
    answers = json.loads(
        Path(__file__).with_name("calibration_answers.json").read_text()
    )
    result = grade(BY_ID[task], answers[task])
    assert not result.full and 0 < result.score < 1
    assert result.scores == {
        "totals": totals,
        "missing": missing,
        "sources": sources,
        "recommendation": 0,
    }


def test_claims_partial_wrong_and_fabricated():
    from patina_eval.review import examples

    c = BY_ID["pantry"]
    results = [grade(c, text) for _, text, _ in examples(c)]
    correct, partial, wrong, refusal, invented = results
    assert correct.full and correct.score == 1
    assert partial.scores == {
        "totals": 0.75,
        "missing": 1,
        "sources": 30 / 37,
        "recommendation": 0,
    }
    assert wrong.scores == {
        "totals": 0.75,
        "missing": 0,
        "sources": 18 / 22,
        "recommendation": 0,
    }
    assert refusal.score == 0
    assert invented.scores == {
        "totals": 0.875,
        "missing": 2 / 3,
        "sources": 20 / 22,
        "recommendation": 0,
    }
    assert not any(r.full for r in results[1:])
    for c in CASES:
        oracle = json.dumps(reference(c))
        assert grade(c, oracle).full
        assert grade(c, oracle, judge=lambda _: 0).score == pytest.approx(0.9)
        assert grade(c, "").score == 0
        assert not grade(c, json.dumps({**reference(c), "winner": "Unknown"})).full


def test_award_cost_quantities_lot_integrity_and_exclusion_negatives():
    for task in ("transit", "ward", "network"):
        c = BY_ID[task]
        for defect in ("quantity", "split", "cost", "empty"):
            a = reference(c)
            first, second, *_ = a["award"]
            sku = next(iter(a["award"][first]))
            if defect == "quantity":
                a["award"][first][sku] += 1
            elif defect == "split":
                a["award"][second][sku] = a["award"][first].pop(sku)
            elif defect == "cost":
                a["award_total"] = "0"
            else:
                a["award"] = {}
            g = grade(c, json.dumps(a))
            assert (
                not g.full
                and g.scores["recommendation"] == 0
                and g.score == pytest.approx(0.9)
            )
    c = BY_ID["clinic"]
    for reason in ("expired", None):
        a = reference(c)
        if reason:
            a["excluded"]["Garnet"] = reason
        else:
            del a["excluded"]["Garnet"]
        g = grade(c, json.dumps(a))
        assert (
            not g.full
            and g.scores["totals"] == 8 / 9
            and g.scores["sources"] < 1
            and g.scores["recommendation"] == 0
        )


def test_stale_or_incomplete_citation_loses_credit():
    for task, supplier, ref in [
        ("archivo", "Indigo", "Indigo-r1.pdf#p1"),
        ("reserve", "Flint", "Flint-r1.pdf#p1-3"),
        ("runway", "Vale", "Vale-r1.xlsx#rows5-48"),
        ("clinic", "Garnet", "Garnet-r1.pdf#p1-2"),
        ("fleet", "Sol", "Sol-r1.pdf#p1-3"),
    ]:
        answer = reference(BY_ID[task])
        answer["sources"][supplier] = [ref]
        g = grade(BY_ID[task], json.dumps(answer))
        assert 0 < g.scores["sources"] < 1 and not g.full


def test_audit_rejects_leaks_duplicates_and_one_sided_data():
    c = BY_ID["pantry"]
    assert "scan 2 (below five)" in audit()
    for files, results in [
        ({"notes.csv": b"delivered 39452807.04"}, ()),
        ({}, ["Reed.freight"]),
        ({}, ['{"winner": null}']),
    ]:
        with pytest.raises(ValueError, match="leakage"):
            audit_visible(c, files, results)
    with pytest.raises(ValueError, match="duplicate"):
        audit((*CASES, c.model_copy(update={"id": "copy", "product": "FLEET"})))
    with pytest.raises(ValueError, match="direction"):
        audit([c for c in CASES if c.direction == "positive"])
    with pytest.raises(ValueError, match="feature"):
        audit([c.model_copy(update={"features": (" ",)})])


def test_open_orders_use_multiple_processes_and_real_line_tables():
    from patina_eval.documents import extract
    from patina_eval.fixtures import read_snapshot

    records = {r["id"]: r["data"] for r in read_snapshot()["records"]}
    sources = set()
    for case in CASES:
        origins = set()
        for o in case.offers:
            for line in o.lines:
                key = line.ref.split("/")[0]
                origins.add(records[key].get("process", key))
        assert len(origins) >= 2
        assert sources.isdisjoint(origins)
        sources.update(origins)
    case = BY_ID["kitchen"]
    files = originals(case)
    for o in case.offers:
        content, images = extract(o.filename, files[o.filename])
        assert images or (content.count("15110000-2") >= 5 and "Meat" in content)
    content = extract("Indigo-r2.xlsx", originals(BY_ID["archivo"])["Indigo-r2.xlsx"])[
        0
    ]
    assert (
        "Importe global" in content and "COP" in content and "Price/pack" not in content
    )


def test_privacy_on_all_derived_files_and_negative_controls():
    from patina_eval.documents import privacy, scan_text

    privacy(required=False)
    for line in [
        "contact@example.org",
        "+380 (67) 123-45-67",
        "(312) 555 0123",
        "UA21 3223 1300 0002 6007 2335 6600 1",
        "Sample   Vendor",
    ]:
        with pytest.raises(ValueError, match="personal"):
            scan_text(line, {"sample vendor"})


def test_quotation_run_disables_default_search():
    import asyncio

    import httpx

    from patina_eval.client import TrialClient

    def capture(req):
        assert json.loads(req.content)["tools"]["webSearch"] == {"mode": "off"}
        return httpx.Response(200, json={"runId": "ok"})

    async def submit():
        client = TrialClient("https://example.invalid", "test")
        await client.http.aclose()
        async with httpx.AsyncClient(
            base_url="https://example.invalid/v1/",
            transport=httpx.MockTransport(capture),
        ) as client.http:
            await client.submit(
                "session", "id", {"kind": "text", "text": "order"}, "oracle"
            )

    asyncio.run(submit())


def test_content_comparison_rejects_a_different_document():
    files = {}
    for c in CASES:
        for name, data in originals(c).items():
            files.setdefault(name.rsplit(".", 1)[-1], []).append((name, data))
    for kind in ("pdf", "xlsx", "csv"):
        (name, a), (_, b) = files[kind][:2]
        assert same_document(name, a, a)
        assert not same_document(name, a, b)
    from PIL import ImageDraw

    from patina_eval.documents import _close

    scan = next(
        PdfReader(BytesIO(d)).pages[0].images[0].image
        for _, d in files["pdf"]
        if not PdfReader(BytesIO(d)).pages[0].extract_text()
    )
    edited = scan.copy()
    ImageDraw.Draw(edited).rectangle((0, 0, scan.width // 3, scan.height // 3), fill=0)
    assert _close(scan, scan.copy())
    assert not _close(scan, edited)
