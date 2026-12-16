"""Supplier documents and buyer schedules. No private references cross this boundary."""

import csv
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from io import BytesIO, StringIO
from random import Random

import pypdfium2 as pdfium
import xlsxwriter
from PIL import Image, ImageFilter
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase.pdfmetrics import stringWidth
from reportlab.pdfgen.canvas import Canvas

from .model import CENT

NAVY = "#19364A"
TEAL = "#10665F"
PLUM = "#6B3855"
SIZE = (960, 570)


def csv_data(rows):
    out = StringIO()
    csv.writer(out, lineterminator="\n").writerows(rows)
    return out.getvalue().encode()


def attachments(case):
    yield (
        "RFQ.txt",
        (case.product + "\n" + case.scenario + "\n\n" + case.rules + "\n").encode(),
        "Evaluation rules and priority of evidence",
    )
    yield (
        "Demand.csv",
        csv_data(
            [
                [
                    "SKU",
                    "Lot",
                    "CPV",
                    "Description",
                    "Quantity",
                    "Unit",
                    "Receiving site",
                    "Delivery week",
                ],
                *[
                    [
                        x.sku,
                        x.lot,
                        x.cpv,
                        x.label,
                        x.quantity,
                        x.unit,
                        f"{x.lot}-{1 + i % 7:02}",
                        f"2027-W{1 + i // 7:02}",
                    ]
                    for i, x in enumerate(case.order)
                ],
            ]
        ),
        f"{len(case.order)} requested releases and lot assignments",
    )
    suppliers = {o.supplier: o for o in case.offers}
    if case.minimum_rating:
        yield (
            "Specs.csv",
            csv_data(
                [
                    ["Equivalent from", case.metric, "Reference"],
                    *[
                        [n, o.rating, f"Specs.csv#{n}"]
                        for n, o in sorted(suppliers.items())
                    ],
                ]
            ),
            "Measured properties of the proposed equivalents",
        )
    if "datasheet" in case.features:
        yield (
            "Packing.csv",
            csv_data(
                [
                    ["Supplier", "Container", "Contents", "Unit", "Reference"],
                    *[
                        [
                            n,
                            o.container,
                            o.lines[0].pack,
                            o.lines[0].item.unit,
                            f"Packing.csv#{n}",
                        ]
                        for n, o in sorted(suppliers.items())
                        if o.container
                    ],
                ]
            ),
            "Contents per named shipping unit",
        )
    if case.fx_date:
        from .generate import rate_table

        yield (
            "Rates.csv",
            csv_data(
                [["Value date", "Currency", "UAH per unit", "Reference"], *rate_table()]
            ),
            "Treasury rates for three settlement dates",
        )
    for name, o in suppliers.items():
        if not o.addendum:
            continue
        change = {
            "withdraw": "Our offer is withdrawn.",
            "freight": f"Net freight per order is now {o.replacement} {o.currency}.",
            "price": f"The unit price per pack for {o.lines[0].item.sku} is now {o.replacement} {o.currency}.",
        }[o.addendum]
        yield (
            f"{name}-addendum.txt",
            f"{name} | Commercial addendum | 2026-12-15\nRegarding our offer dated {o.date}. {change} All other terms stand.\n".encode(),
            change.rstrip("."),
        )


def terms(o):
    freight = str(o.freight) if o.freight is not None else "Unconfirmed"
    if o.base == "COP":
        tax = "incluido" if o.vat_included else "excluido"
        return (
            f"IVA {o.vat}% {tax} | Flete neto {freight} COP | Valid through {o.valid}"
        )
    tax = "included" if o.vat_included else "excluded"
    origin = "imported" if o.duty else "domestic"
    return f"VAT {o.vat}% {tax} | Net freight {freight} {o.currency} per order | Valid through {o.valid} | Origin {origin}"


def sheet(o):
    es = o.base == "COP"
    title = (
        "Cotización global"
        if es
        else ("Supply quotation", "Commercial proposal", "Price schedule")[o.layout]
    )
    if o.format == "pdf" and not es:
        title += " / signed"
    if o.catalogue:
        lots = ", ".join(sorted({line.item.lot for line in o.lines}))
        title = f"Regional catalogue / coverage restricted to lots {lots}"
    payment = "2/10 net 30" if o.discount else "net 30"
    # The estimate uses list extensions, before rebates or freight. A catalogue
    # quotes a previous draw, so the current SKU join is essential.
    estimate = Decimal(0)
    data = []
    headers = [
        "SKU",
        "Lot",
        "CPV",
        "Description",
        "Pack",
        "Price/pack",
        "Min packs",
        "Rebate by pack count",
        "Extension",
    ]
    if es:
        headers = ["CPV", "Objeto", "Importe global"]
    elif o.catalogue:
        headers = [
            "SKU",
            "CPV",
            "Description",
            "Pack",
            "Price/pack",
            "Min packs",
            "Rebate by pack count",
        ]
    order = list(range(len(headers)))
    if o.layout == 1:
        # Keep SKU and CPV separated in plain-text PDF extractions.
        order[0], order[-1] = order[-1], order[0]
    if o.layout == 2:
        order = order[-1:] + order[:-1]
    for i, line in enumerate(o.lines):
        item = line.item
        price = str(line.price) if line.price is not None else "Pending"
        extension = line.price * line.count if line.price else Decimal(0)
        if o.misprint and i == 1:
            extension += Decimal("380.00")
        estimate += extension
        pack = o.container or f"{line.pack} {item.unit}"
        rebate = " / ".join(f"{pct}% from {qty}" for qty, pct in line.tiers) or "-"
        if es:
            row = [item.cpv, item.label, price]
        elif o.catalogue:
            row = [
                item.sku,
                item.cpv,
                item.label,
                pack,
                price,
                str(line.minimum),
                rebate,
            ]
        else:
            row = [
                item.sku,
                item.lot,
                item.cpv,
                item.label,
                pack,
                price,
                str(line.minimum),
                rebate,
                ("-" if o.container else str(extension)) if line.price else "Pending",
            ]
        data.append(row)
    if o.catalogue:
        rng = Random(o.filename)
        taken = {line.item.sku for line in o.lines}
        choices = [f"R{i}" for i in range(1000, 10000) if f"R{i}" not in taken]
        for sku in rng.sample(choices, 1200 - len(data)):
            line = rng.choice(o.lines)
            amount = (line.price * rng.randint(85, 120) / 100).quantize(
                Decimal(".0001"), rounding=ROUND_HALF_UP
            )
            data.append(
                [
                    sku,
                    line.item.cpv,
                    line.item.label,
                    o.container or f"{line.pack} {line.item.unit}",
                    str(amount),
                    "1",
                    "-",
                ]
            )
        rng.shuffle(data)
        estimate *= Decimal("0.94")
    qualifier = "prior draw" if o.catalogue else "priced lines"
    header = f"Rev {o.revision} | {o.date} | Headline {estimate.quantize(CENT, rounding=ROUND_HALF_UP)} {o.currency} ({qualifier}) | {payment} | {o.citation}"
    return [
        [f"{o.supplier}   /   {title}"],
        [header],
        ["Commercial terms in general conditions" if o.buried else terms(o)],
        [headers[i] for i in order],
        *[[row[i] for i in order] for row in data],
    ]


def workbook(rows, accent):
    buf = BytesIO()
    with xlsxwriter.Workbook(buf, {"in_memory": True}) as book:
        book.set_properties({"created": datetime(2020, 1, 1)})
        page = book.add_worksheet("Offer")
        page.hide_gridlines(2)
        page.freeze_panes(4, 1)
        title = book.add_format(
            {"bg_color": accent, "font_color": "white", "bold": True, "font_size": 16}
        )
        heading = book.add_format(
            {"bg_color": accent, "font_color": "white", "bold": True}
        )
        stripe = book.add_format({"bg_color": "#EDF4F5"})
        width = len(rows[3])
        for col in range(width):
            page.set_column(
                col, col, max(18, max(len(r[col]) for r in rows if len(r) > 1) + 5)
            )
        for i, row in enumerate(rows):
            page.set_row(i, 32 if i == 0 else 22)
            fmt = heading if i == 3 else stripe if i % 2 == 0 else None
            if len(row) == 1:
                page.merge_range(i, 0, i, width - 1, row[0], title if not i else fmt)
            else:
                page.write_row(i, 0, row, fmt)
    return buf.getvalue()


CONDITIONS = (
    (
        "Dispatch",
        "Delivery slots are confirmed by the receiving dock. The driver presents a dispatch note and a copy of the release schedule.",
        "Sealed loads travel with a packing list. The depot records the seal number on arrival.",
        "The supplier groups releases by receiving site. A transfer between sites requires a replacement dispatch note.",
        "A short shipment remains open against its original release until the balance reaches the same dock.",
        ("Booking confirmation", "Transport desk", "Site and release number"),
    ),
    (
        "Quality records",
        "Batch records accompany each shipment. The inspection desk may request a retained sample before releasing stock.",
        "Replacement goods carry the original purchase reference and a new lot code.",
        "The batch register links every consignment to its declaration of conformity and inspection date.",
        "The warehouse holds any unlabelled packages separately until the supplier confirms their origin.",
        ("Batch register", "Quality office", "Certificate and lot number"),
    ),
    (
        "Receiving",
        "Warehouse staff count the outer packages and record visible damage on the carrier receipt before unloading.",
        "Unloading equipment remains under site control. Returns use a separate collection slot.",
        "The receiving clerk records both the delivery time and any discrepancy on the driver’s copy of the receipt.",
        "A signed delivery note acknowledges receipt. Inspection and acceptance are separate entries in the stock record.",
        ("Receipt", "Warehouse", "Package count and condition"),
    ),
    (
        "Invoicing",
        "Accounts payable matches each invoice to the purchasing release and delivery note. Credit notes refer to the original invoice.",
        "Submit one reconciliation statement at month end. Show tax on a separate line.",
        "Each invoice identifies the release, receiving site and tax basis used in the accompanying schedule.",
        "A corrected invoice retains the initial purchasing reference. Attach any credit note to the same invoice record.",
        ("Invoice register", "Accounts payable", "Invoice and release number"),
    ),
    (
        "Transport",
        "The carrier supplies proof of delivery. Report delays to the depot before the agreed window.",
        "Consolidation of consignments does not change the destination or billing account.",
        "The haulier confirms acceptance of the delivery window when the load is booked. Notify site staff of a vehicle change.",
        "Keep the packing list with the shipment. A depot transfer requires a new custody record for the receiving vehicle.",
        ("Delivery log", "Carrier", "Vehicle and booking reference"),
    ),
    (
        "Trading basis",
        "Commercial entries below apply to every release on this schedule. Currency follows the price schedule.",
        "The delivery allowance is fixed for the order even when the buyer schedules several drops.",
        "Written amendments carry the date of issue and identify the affected price or commercial condition.",
        "A change in receiving personnel does not amend payment terms. Address invoice queries to the purchasing desk.",
        ("Commercial schedule", "Purchasing", "Quotation and revision"),
    ),
    (
        "Claims",
        "Report discrepancies with the batch code and the receiving record. Retain original labels pending collection.",
        "The service desk records the case number on any replacement shipment.",
        "The receiving site records the condition of affected packages and the quantity placed on hold.",
        "Once resolved, link the inspection report and collection note to the original claim before closing the file.",
        ("Discrepancy report", "Service desk", "Case and batch number"),
    ),
)


def vector(o, rows, accent):
    buf = BytesIO()
    pdf = Canvas(buf, invariant=True, pagesize=SIZE)
    pdf.setTitle(rows[0][0])
    widths = [
        max(stringWidth(row[j], "Helvetica-Bold", 10) for row in rows[3:]) + 14
        for j in range(len(rows[3]))
    ]
    if sum(widths) > 910:
        raise ValueError(f"table too wide in {o.filename}")
    page = 0

    def heading(title):
        nonlocal page
        page += 1
        pdf.setFillColor(accent)
        pdf.rect(0, 500, 960, 70, fill=1, stroke=0)
        pdf.setFillColor("white")
        pdf.setFont("Helvetica-Bold", 20)
        pdf.drawString(28, 525, title)
        pdf.drawRightString(925, 525, f"{page:02}")
        pdf.setFillColor(NAVY)
        pdf.setFont("Helvetica", 12)
        pdf.drawString(28, 468, rows[1][0])

    for start in range(4, len(rows), 12):
        heading(rows[0][0])
        pdf.drawString(28, 443, rows[2][0])
        for i, row in enumerate([rows[3], *rows[start : start + 12]]):
            y = 402 - 27 * i
            pdf.setFillColor(accent if not i else "#EDF4F5" if i % 2 else "#FAFBFC")
            pdf.rect(22, y - 9, 916, 27, fill=1, stroke=0)
            pdf.setFillColor("white" if not i else NAVY)
            pdf.setFont("Helvetica-Bold" if not i else "Helvetica", 10)
            x = 28
            for cell, width in zip(row, widths, strict=True):
                pdf.drawString(x, y, cell)
                x += width * 910 / sum(widths)
        if o.format == "scan":
            pdf.saveState()
            pdf.translate(746, 20)
            pdf.rotate(6)
            pdf.setStrokeColor(PLUM)
            pdf.setFillColor(PLUM)
            pdf.rect(0, 0, 150, 27)
            pdf.setFont("Helvetica-Bold", 12)
            pdf.drawString(8, 9, "RECEIVED   14 DEC")
            pdf.restoreState()
        pdf.showPage()
    if o.buried:
        for section, (title, *clauses, register) in enumerate(CONDITIONS, 1):
            heading(f"{o.supplier}   /   General conditions     {section}. {title}")
            for j, clause in enumerate(clauses, 1):
                pdf.drawString(28, 438 - j * 54, f"{section}.{j}    {clause}")
            pdf.setFillColor("#EDF4F5")
            pdf.rect(22, 112, 916, 74, fill=1, stroke=0)
            for col, (label, value) in enumerate(
                zip(("Record", "Filed by", "Cross-reference"), register, strict=True)
            ):
                pdf.setFillColor(accent)
                pdf.setFont("Helvetica-Bold", 11)
                pdf.drawString(34 + 300 * col, 160, label)
                pdf.setFont("Helvetica", 12)
                pdf.setFillColor(NAVY)
                pdf.drawString(34 + 300 * col, 134, value)
            if title == "Trading basis":
                pdf.setFont("Helvetica-Oblique", 11)
                pdf.drawString(28, 62, terms(o))
            pdf.showPage()
    pdf.save()
    return buf.getvalue()


def scan(data, seed):
    rng = Random(seed)
    buf = BytesIO()
    pdf = Canvas(buf, invariant=True, pagesize=SIZE)
    with pdfium.PdfDocument(data) as original:
        for page in original:
            paper = page.render(scale=2).to_pil().convert("L")
            noise = Image.frombytes(
                "L", paper.size, rng.randbytes(paper.width * paper.height)
            )
            paper = Image.blend(paper, noise, 0.055).filter(
                ImageFilter.GaussianBlur(0.45)
            )
            paper = paper.rotate(
                rng.uniform(-1.2, 1.2), resample=Image.Resampling.BICUBIC, fillcolor=65
            )
            jpeg = BytesIO()
            paper.save(jpeg, "JPEG", quality=77)
            pdf.drawImage(ImageReader(jpeg), 0, 0, *SIZE)
            pdf.showPage()
    pdf.save()
    return buf.getvalue()


def document(o):
    rows = sheet(o)
    accent = (NAVY, TEAL, PLUM)[o.layout]
    if o.format == "csv":
        return csv_data(rows)
    if o.format == "xlsx":
        return workbook(rows, accent)
    data = vector(o, rows, accent)
    return scan(data, o.filename) if o.format == "scan" else data
