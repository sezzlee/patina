"""Population statistics and six derived planning workbooks."""

import csv
import re
from collections import defaultdict
from datetime import datetime
from io import BytesIO, StringIO
from random import Random
from zipfile import BadZipFile, ZipFile, ZipInfo

from openpyxl import Workbook, load_workbook
from openpyxl.formula.tokenizer import Token, Tokenizer, TokenizerError
from openpyxl.styles import Font, PatternFill
from openpyxl.utils.cell import COORD_RE
from openpyxl.workbook.defined_name import DefinedName

from .base import DATA, Case, Output, pdf


def encode(book):
    book.properties.created = datetime(2026, 1, 1)
    raw, stable = BytesIO(), BytesIO()
    book.save(raw)
    with ZipFile(raw) as source, ZipFile(stable, "w") as dest:
        for name in sorted(source.namelist()):
            data = source.read(name)
            if name == "docProps/core.xml":
                data = re.sub(
                    rb"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", b"2026-01-01T00:00:00Z", data
                )
            dest.writestr(ZipInfo(name), data, compress_type=8)
    return stable.getvalue()


def sheet(book, title, header, rows):
    ws = book.create_sheet(title)
    ws.append(header)
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="254960")
        ws.column_dimensions[cell.column_letter].width = 19
    for row in rows:
        ws.append(row)
    ws.freeze_panes = "B2"
    ws.auto_filter.ref = ws.dimensions
    return ws


def csv_file(rows, delimiter=","):
    out = StringIO()
    csv.writer(out, delimiter=delimiter, lineterminator="\n").writerows(rows)
    return out.getvalue().encode()


def fingerprint(book, editable):
    def names(scope):
        # DefinedName equality omits the destination (attr_text).
        return {
            key: (dict(name), name.attr_text)
            for key, name in scope.defined_names.items()
        }

    def cells(ws):
        for row in ws:
            for c in row:
                yield (
                    c.coordinate,
                    None
                    if ws.title == "Plan" and c.coordinate in editable
                    else (c.data_type, c.value),
                    c.number_format,
                    *[
                        str(getattr(c, k))
                        for k in ("font", "fill", "alignment", "border", "protection")
                    ],
                )

    return (
        names(book),
        [
            (
                s.title,
                s.sheet_state,
                s.freeze_panes,
                names(s),
                s.auto_filter,
                s.sheet_properties.filterMode,
                s.sheet_format,
                str(s.merged_cells),
                {k: dict(v) for k, v in s.row_dimensions.items()},
                {k: dict(v) for k, v in s.column_dimensions.items()},
                list(cells(s)),
            )
            for s in book
        ],
    )


def formula_tokens(formula):
    # Compare the requested form token by token. Whitespace cannot join
    # separate names, and only a complete A1 reference can lose its anchors.
    result = []
    for token in Tokenizer(formula).items:
        if token.type == Token.WSPACE:
            continue
        value = token.value.upper()
        if token.subtype == Token.RANGE and COORD_RE.fullmatch(value):
            value = value.replace("$", "")
        result.append((token.type, token.subtype, value))
    return result


def same(cell, want):
    got = cell.value
    if isinstance(want, str) and want.startswith("="):
        if cell.data_type != "f" or not isinstance(got, str):
            return False
        try:
            return formula_tokens(got) == formula_tokens(want)
        except (TokenizerError, IndexError):
            # An unmatched closing delimiter can underflow the tokenizer stack.
            return False
    return type(got) is type(want) and got == want


def grader(template, expected):
    original = fingerprint(load_workbook(BytesIO(template)), expected)

    def grade(output):
        zero = {"targets": 0, "preservation": 0}
        if set(output.files) != {"release.xlsx"}:
            return zero
        try:
            raw = BytesIO(output.files["release.xlsx"])
            with ZipFile(raw) as archive:
                if sum(f.file_size for f in archive.infolist()) > 8_000_000:
                    return zero
            book = load_workbook(raw)
            if any(s.max_row > 1500 or s.max_column > 24 for s in book):
                return zero
            preserved = fingerprint(book, expected) == original
            valid = sum(
                same(book["Plan"][key], value) for key, value in expected.items()
            )
        except (
            BadZipFile,
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            OSError,
            SyntaxError,
            AttributeError,
        ):
            return zero
        coverage = valid / len(expected)
        return {"targets": coverage, "preservation": coverage if preserved else 0}

    return grade


def build(index, key, tier, title):
    rng = Random(81230 + index)
    population = {}
    with (DATA / "workbooks/population.csv").open() as file:
        for row in csv.DictReader(file):
            population[row["iso"], int(row["year"])] = int(row["people"])
    codes = sorted({c for c, _ in population})
    rng.shuffle(codes)
    period = 2018 + index
    rows = [(c, population[c, period - 1], population[c, period]) for c in codes]
    book = Workbook()
    book.remove(book.active)
    extra = {}
    expected, quick = {}, {}
    if key in ("delta", "grant"):
        plan = sheet(
            book,
            "Plan",
            ["ISO", str(period - 1), str(period), "Change", "Tranches"],
            [
                (c, a, b, f"=C{i}-B{i}", f"=ROUNDUP(MAX(0,D{i})/Unit,0)")
                for i, (c, a, b) in enumerate(rows, 2)
            ],
        )
        for i in range(2, len(rows) + 2):
            if rng.random() < 0.38:
                plan[f"D{i}"] = f"=C{i}-B{i - 1}"
            expected[f"D{i}"] = f"=C{i}-B{i}"
            quick[f"D{i}"] = plan[f"D{i}"].value
            if key == "grant":
                if i % 3:
                    plan[f"E{i}"] = f"=ROUNDUP(D{i}/10000,0)"
                expected[f"E{i}"] = f"=ROUNDUP(MAX(0,D{i})/Unit,0)"
                quick[f"E{i}"] = plan[f"E{i}"].value
        rules = "Repair column D throughout with live row formulas of the form =C2-B2. Leave E intact."
        if key == "grant":
            rules = "Restore both D and E throughout. The audit office requires the formula forms in circular.pdf."
            extra["circular.pdf"] = pdf(
                "Grant tranches / circular 17",
                [
                    "Supersedes the fixed 10,000 resident policy. No tranches on a loss.",
                    "D2 =C2-B2       E2 =ROUNDUP(MAX(0,D2)/Unit,0)",
                    "Adjust row references for each territory. Unit is the current funding denominator.",
                ],
            )
    elif key == "revision":
        postings = []
        for i, (code, _, b) in enumerate(rows, 2):
            for rev, status in [
                (1, "signed"),
                (2, "void" if i % 3 == 0 else "signed"),
                (3, "draft"),
            ]:
                value = b + rng.randint(-99, 99)
                postings.append((code, rev, status, value))
                if status == "signed":
                    expected[f"D{i}"] = value
                quick[f"D{i}"] = value
            expected[f"E{i}"] = expected[f"D{i}"] - b
            quick[f"E{i}"] = value - b
        rng.shuffle(postings)
        plan = sheet(
            book,
            "Plan",
            ["ISO", "Prior", "Filed", "Accepted", "Variance"],
            [(*r, None, None) for r in rows],
        )
        sheet(book, "Notices", ["ISO", "Revision", "Status", "People"], postings)
        rules = "Reconcile Plan to Notices by ISO. D is population at the highest signed revision. E is signed population less filed. Void and draft notices have no effect. Write integers."
    elif key == "monthly":
        months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun"]
        plan = sheet(
            book, "Plan", ["ISO", *months], [(c, *([None] * 6)) for c in codes]
        )
        for m, name in enumerate(months):
            records = []
            for i, (c, _, b) in enumerate(rows, 2):
                raw = b // rng.randint(1000, 8000)
                v = raw + rng.randint(3, 79)
                cell = f"{chr(66 + m)}{i}"
                for rev, n in enumerate((raw, v), 1):
                    records.append(
                        [c, rev, n]
                        if m % 2 == 0
                        else [f"{n / 1000:.3f}".replace(".", ","), c, rev]
                    )
                expected[cell] = v
                quick[cell] = raw
            rng.shuffle(records)
            header = (
                ["iso", "version", "people"]
                if m % 2 == 0
                else ["thousands", "territory", "issue"]
            )
            extra[name + ".csv"] = csv_file([header, *records], ";" if m % 2 else ",")
        rules = "Consolidate Jan through Jun extracts in B:G as whole people by ISO and month. Highest version (issue) replaces earlier entries. Semicolon files report thousands using decimal commas."
    elif key == "pivot":
        segments = ["Metro", "Coastal", "Rural", "Island"]
        plan = sheet(
            book,
            "Plan",
            ["Segment", *range(2017, 2024)],
            [(s, *([None] * 7)) for s in segments],
        )
        records = []
        for i, c in enumerate(codes):
            for y in range(2017, 2024):
                n = population[c, y]
                records.append((c, segments[i % 4], y, "posted", n))
                if i % 3 == 0:
                    records.append(
                        (c, segments[i % 4], y, "reversal", rng.randrange(100, 3000))
                    )
                if i % 4 == 0:
                    records.append((c, segments[i % 4], y, "pending", n // 100))
        rng.shuffle(records)
        extra["ledger.csv"] = csv_file(
            [("iso", "segment", "year", "state", "base"), *records]
        )
        expected, quick = defaultdict(int), defaultdict(int)
        for _, seg, y, state, n in records:
            cell = f"{chr(66 + y - 2017)}{segments.index(seg) + 2}"
            expected[cell] += n * {"posted": 1, "reversal": -1, "pending": 0}[state]
            quick[cell] += n
        rules = "Produce the annual funding-base pivot in Plan B:H, grouped by segment and year. Sum posted, subtract reversal amounts, ignore pending. Write integer values."
    else:
        plan = sheet(
            book,
            "Plan",
            ["ISO", "Prior", "Current", "Base", "Final"],
            [(*r, None, None) for r in rows],
        )
        fund = 10000
        total = sum(b for _, _, b in rows)
        weights = [divmod(fund * b, total) for _, _, b in rows]
        order = sorted(range(len(rows)), key=lambda j: (-weights[j][1], codes[j]))
        seats = set(order[: fund - sum(a for a, _ in weights)])
        for j, (base, remainder) in enumerate(weights):
            expected[f"D{j + 2}"] = quick[f"D{j + 2}"] = base
            expected[f"E{j + 2}"] = base + int(j in seats)
            quick[f"E{j + 2}"] = base
        rules = "Allocate the fund using Current as weight. Record floor allocations in D and final allocations in E, as integers. Follow the effective amendment in funding.pdf."
        extra["funding.pdf"] = pdf(
            "District fund / allocation circular",
            [
                "Draft A - 9,500 places. Round quotas to nearest place.",
                "Appendix - rules for the prior fiscal period do not carry forward.",
                "Adopted amendment C replaces A. Distribute exactly 10,000 places.",
                "Floor each proportional quota. Distribute residual places one per territory",
                "in descending fractional-remainder order. Break ties by ISO ascending.",
            ],
        )
    for row in plan.iter_rows(min_row=2, min_col=2):
        for cell in row:
            cell.number_format = "#,##0;[Red](#,##0)"
    sheet(
        book,
        "Control",
        ["Register", "Value"],
        [
            ("Unit", rng.choice([12000, 15000, 18000])),
            ("Data rows", f"=COUNTA(Plan!A2:A{plan.max_row})"),
        ],
    )
    book.defined_names.add(DefinedName("Unit", attr_text="'Control'!$B$2"))
    template = encode(book)

    def artifact(values, damage=False):
        edited = load_workbook(BytesIO(template))
        for addr, value in values.items():
            edited["Plan"][addr] = value
        if damage:
            del edited.defined_names["Unit"]
        return Output(files={"release.xlsx": encode(edited)})

    prompt = (
        rules
        + " Submit release.xlsx as an edited copy of source.xlsx. Only change requested Plan cells below the headers. Preserve other cells, sheets, formatting, filters, frozen panes and names. Keep inputs unchanged."
    )
    return Case(
        "workbooks",
        key,
        tier,
        title,
        "edit",
        "world-bank",
        (prompt,),
        {"source.xlsx": template, **extra},
        f"release.xlsx with {len(expected)} correct Plan cells and original structure. "
        + rules,
        grader(template, expected),
        artifact(expected),
        artifact({k: 0 for k in expected}),
        artifact(expected, True),
        artifact(quick),
    )


def cases():
    for i, args in enumerate(
        [
            ("delta", "standard", "Repair shifted annual changes"),
            ("revision", "standard", "Reconcile signed notices"),
            ("grant", "hard", "Restore grant tranche formulas"),
            ("monthly", "hard", "Consolidate six drifting extracts"),
            ("pivot", "hard", "Pivot the funding ledger"),
            ("seats", "expert", "Apportion amended district fund"),
        ]
    ):
        yield build(i, *args)
