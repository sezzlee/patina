"""Rate-limited discovery and replay. Only project explicitly allowed fields."""

import csv
import json
import re
import time
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from urllib.parse import urlencode
from xml.etree import ElementTree

import httpx

from . import CACHE, SNAPSHOT, read_snapshot, save

PROZORRO = "https://public-api.prozorro.gov.ua/api/2.5/tenders"
SECOP = "https://www.datos.gov.co/resource/wi7w-2nvm.json"
CPV = "https://raw.githubusercontent.com/OP-TED/eForms-SDK/1ee66d305497d8848b7dd66d205e19e9bb1db958/codelists/cpv.gc"
METHODS = {"priceQuotation", "aboveThreshold", "belowThreshold"}


def cached(url):
    return CACHE / (sha256(url.encode()).hexdigest() + ".raw")


def download(client, url):
    path = cached(url)
    if not path.exists():
        path.parent.mkdir(exist_ok=True)
        for delay in (1, 3, 10):
            time.sleep(delay)
            try:
                response = client.get(url)
            except httpx.TransportError:
                if delay == 10:
                    raise
                continue
            if response.status_code not in (429, 502, 503, 504):
                break
            retry = response.headers.get("retry-after", "0")
            if not retry.isdecimal():
                response.raise_for_status()
            time.sleep(int(retry))
        response.raise_for_status()
        temp = path.with_suffix(".part")
        temp.write_bytes(response.content)
        temp.replace(path)
    return path


def eligible(row):
    return row["status"] == "complete" and row["procurementMethodType"] in METHODS


def tender(d):
    items = d.get("items", [])
    if not (
        eligible(d)
        and d.get("mainProcurementCategory") == "goods"
        and 2 <= len(items) <= 8
    ):
        return None
    lines = []
    for item in items:
        code = item["classification"]["id"]
        unit = item["unit"]["code"]
        if not re.fullmatch(r"\d{8}-\d", code) or not re.fullmatch(
            "[A-Z0-9]{1,3}", unit
        ):
            return None
        lines.append([code, unit, format(Decimal(item["quantity"]).normalize(), "f")])
    bids = []
    for bid in d.get("bids", []):
        if bid["status"] != "active" or not bid.get("items"):
            continue
        indexed = {i["id"]: i for i in bid["items"]}
        if not all(i["id"] in indexed for i in items):
            continue
        prices = []
        for item in items:
            line = indexed[item["id"]]
            value = line["unit"].get("value", {})
            if (
                line["unit"]["code"] != item["unit"]["code"]
                or line["quantity"] != item["quantity"]
                or value.get("currency") != "UAH"
                or bid.get("value", {}).get("currency") != "UAH"
                or not isinstance(value.get("valueAddedTaxIncluded"), bool)
                or value.get("amount", 0) <= 0
            ):
                break
            prices.append([str(value["amount"]), value["valueAddedTaxIncluded"]])
        if len(prices) == len(items):
            bids.append(prices)
    if len(bids) >= 3:
        return {
            "date": d["dateCreated"][:10],
            "currency": "UAH",
            "items": lines,
            "bids": bids,
        }


def discover(client, pages):
    url = PROZORRO + "?limit=100&descending=1&opt_fields=status,procurementMethodType"
    for _ in range(pages):
        listing = json.loads(download(client, url).read_bytes())
        for row in listing["data"]:
            if eligible(row):
                key = row["id"]
                raw = download(client, PROZORRO + "/" + key)
                candidate = tender(
                    json.loads(raw.read_bytes(), parse_float=Decimal)["data"]
                )
                if candidate:
                    print(
                        key, len(candidate["bids"]), *[i[0] for i in candidate["items"]]
                    )
        url = (
            PROZORRO
            + "?"
            + urlencode(
                {
                    "limit": 100,
                    "descending": 1,
                    "opt_fields": "status,procurementMethodType",
                    "offset": listing["next_page"]["offset"],
                }
            )
        )


def endpoint(source, key):
    if source == "Prozorro":
        return PROZORRO + "/" + key
    if source == "SECOP":
        return SECOP + "?" + urlencode({"identificador_de_la_oferta": key, "$limit": 1})
    if source == "Open Prices":
        return "https://prices.openfoodfacts.org/api/v1/prices?price_is_discounted=true&size=50"
    if source == "CPV":
        return CPV
    if source == "NBU":
        return (
            "https://bank.gov.ua/NBUStatService/v1/statdirectory/exchange?valcode=EUR&date="
            + key.replace("-", "")
            + "&json"
        )
    if source == "ECB":
        currency, day = key.split("/")
        return f"https://data-api.ecb.europa.eu/service/data/EXR/D.{currency}.EUR.SP00.A?format=csvdata&startPeriod={day}&endPeriod={day}"
    raise ValueError(source)


def project(source, key, raw):
    if source == "CPV":
        codes = set(key.split(","))
        labels = {}
        for _, row in ElementTree.iterparse(raw):
            if row.tag == "Row":
                code = row.findtext("Value[@ColumnRef='code']/SimpleValue")
                if code in codes:
                    labels[code] = row.findtext(
                        "Value[@ColumnRef='eng_label']/SimpleValue"
                    )
                row.clear()
        if labels.keys() == codes:
            return labels
    elif source == "ECB":
        currency, day = key.split("/")
        [rate] = csv.DictReader(raw.read_text().splitlines())
        if rate["TIME_PERIOD"] == day and rate["CURRENCY"] == currency:
            return str(Decimal(rate["OBS_VALUE"]))
    else:
        d = json.loads(raw.read_bytes(), parse_float=Decimal)
        if source == "Prozorro" and d["data"]["id"] == key:
            return tender(d["data"])
        if source == "SECOP":
            [offer] = d
            process = offer["id_del_proceso_de_compra"]
            if (
                offer["identificador_de_la_oferta"] == key
                and offer["moneda"] == "COP"
                and re.fullmatch(r"CO1\.BDOS\.\d+", process)
            ):
                return {
                    "process": process,
                    "date": offer["fecha_de_registro"][:10],
                    "currency": "COP",
                    "amount": str(Decimal(offer["valor_de_la_oferta"])),
                }
        if source == "NBU":
            [eur] = d
            if eur["cc"] == "EUR" and eur["exchangedate"] == datetime.fromisoformat(
                key
            ).strftime("%d.%m.%Y"):
                return str(eur["rate"])
        if source == "Open Prices" and str(d["id"]) == key:
            product = d.get("product") or {}
            pieces = re.fullmatch(r"(\d+) pcs", product.get("quantity") or "")
            return {
                "size": int(pieces[1]) if pieces else product.get("product_quantity"),
                "unit": "pcs" if pieces else product.get("product_quantity_unit"),
                "price_per": d["price_per"],
                "currency": d["currency"],
                "price": str(d["price"]),
                "regular": str(d["price_without_discount"]),
            }
    raise ValueError(f"unexpected {source} response for {key}")


def names(records, *, required):
    for record in records:
        source = record["source"]
        if source not in ("Prozorro", "SECOP"):
            continue
        raw = cached(endpoint(source, record["id"]))
        if not raw.exists() and not required:
            continue
        if sha256(raw.read_bytes()).hexdigest() != record["sha256"]:
            raise ValueError("cached record changed")
        d = json.loads(raw.read_bytes())
        if source == "SECOP":
            yield d[0]["nombre_proveedor"]
        else:
            for b in d["data"]["bids"]:
                for t in b["tenderers"]:
                    yield t["name"]
                    if legal := t["identifier"].get("legalName"):
                        yield legal


def fetch(pages=0):
    with httpx.Client(
        headers={"User-Agent": "PatinaEval/1 (private procurement research)"},
        timeout=90,
        follow_redirects=True,
    ) as client:
        if pages:
            return discover(client, pages)
        snapshot = read_snapshot()
        for rec in snapshot["records"]:
            source, key = rec["source"], rec["id"]
            raw = download(client, endpoint(source, key))
            fetched = raw.stat().st_mtime
            if source == "Open Prices":
                listing = json.loads(raw.read_bytes())
                [item] = [item for item in listing["items"] if str(item["id"]) == key]
                record = CACHE / ("open-prices-" + key + ".json")
                save(record, item)
                raw = record
            digest = sha256(raw.read_bytes()).hexdigest()
            if rec.get("sha256", digest) != digest:
                raise ValueError(
                    f"{source} {key} changed. Review before pinning a new revision."
                )
            values = project(source, key, raw)
            if values is None:
                raise ValueError(f"ineligible {source} {key}")
            if "data" in rec and rec["data"] != values:
                raise ValueError(f"{source} {key} projection changed")
            rec.setdefault(
                "fetched",
                datetime.fromtimestamp(fetched, UTC).isoformat(timespec="seconds"),
            )
            rec.update(sha256=digest, data=values)
        save(SNAPSHOT, snapshot)
