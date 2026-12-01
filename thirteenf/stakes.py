"""13D / 13G stake filings by tracked funds: issuer, % of class, shares, event and filing dates.

A 13D (active) or 13G (passive) is due within days of crossing 5% of a class, so it is the
most current signal between quarterly 13Fs. Both the structured XML schedules (from Dec 2024)
and the legacy text filings are read; fields that cannot be parsed are left empty, never guessed.
Results are cached by accession in data/13f/stakes.json, so each filing is fetched once.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from xml.etree import ElementTree as ET

from . import edgar

FORMS = ("SC 13D", "SC 13D/A", "SC 13G", "SC 13G/A", "SCHEDULE 13D", "SCHEDULE 13D/A", "SCHEDULE 13G", "SCHEDULE 13G/A")
SINCE = "2023-01-01"


def _subject(header_text: str) -> tuple[str, str]:
    m = re.search(r"SUBJECT COMPANY:.*?COMPANY CONFORMED NAME:\s*(.+?)\n.*?CENTRAL INDEX KEY:\s*(\d+)", header_text, re.S)
    return (m.group(1).strip(), m.group(2).strip()) if m else ("", "")


def parse_xml_schedule(xml: bytes) -> dict:
    """Structured SCHEDULE 13D/13G primary_doc.xml -> issuer, cusip, percent, shares, event date."""
    root = ET.fromstring(xml)
    for el in root.iter():
        if "}" in el.tag:
            el.tag = el.tag.split("}", 1)[1]

    def first(*tags):                       # tag names differ in case between schedule versions
        want = [t.lower() for t in tags]
        for t in want:
            for e in root.iter():
                if e.tag.lower() == t and (e.text or "").strip():
                    return e.text.strip()
        return ""
    pcts = [float(e.text) for e in root.iter() if e.tag.lower().startswith("percentofclass") and e.text and re.match(r"^[\d.]+$", e.text.strip())]
    shares = [float(e.text) for e in root.iter() if e.tag.lower() in ("aggregateamountowned", "reportingpersonbeneficiallyownedaggregatenumberofshares") and e.text and re.match(r"^[\d.]+$", e.text.strip())]
    return {"issuer": first("issuerName", "nameOfIssuer"), "cusip": first("issuerCusip", "cusipNumber", "cusip"),
            "pct": max(pcts) if pcts else None, "shares": max(shares) if shares else None,
            "event": first("dateOfEvent", "eventDateRequiresFilingThisStatement")}


def parse_text_schedule(text: str) -> dict:
    """Legacy SC 13D / 13G text -> percent of class, shares, cusip (best effort)."""
    t = re.sub(r"<[^>]+>", " ", text)
    t = re.sub(r"&nbsp;|&#160;", " ", t)
    pct = re.findall(r"PERCENT\s+OF\s+CLASS\s+REPRESENTED\s+BY\s+AMOUNT\s+IN\s+ROW\s*\(?\s*(?:9|11)\s*\)?\s*[:\-]?\s*([\d.]+)\s*%", t, re.I)
    sh = re.findall(r"AGGREGATE\s+AMOUNT\s+BENEFICIALLY\s+OWNED\s+BY\s+EACH\s+REPORTING\s+PERSON\s*[:\-]?\s*([\d,]{3,})", t, re.I)
    cusip = re.search(r"([0-9A-Z]{6}[0-9A-Z]{2}[0-9])\s*\(?\s*CUSIP", t) or re.search(r"CUSIP\s*(?:No\.?|Number|#)?\s*[:\-]?\s*([0-9A-Z]{9})\b", t)
    ev = re.search(r"([A-Z][a-z]+\.?\s+\d{1,2},\s+\d{4}|\d{1,2}/\d{1,2}/\d{4})\s*\(?\s*Date\s+of\s+Event", t)
    return {"pct": max(map(float, pct)) if pct else None,
            "shares": max(float(s.replace(",", "")) for s in sh) if sh else None,
            "cusip": cusip.group(1) if cusip else "", "event": ev.group(1) if ev else ""}


def collect(funds: list[dict], cache_path: Path, since: str = SINCE, max_new: int = 600) -> list[dict]:
    """Refresh the stake cache for all funds; returns every cached stake, newest first."""
    try:
        cache = json.loads(cache_path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        cache = {}
    fetched = 0
    for f in funds:
        sub = edgar.submissions(f["cik"])
        if not sub:
            continue
        for r in edgar.filing_rows(sub, FORMS):
            acc = r["accessionNumber"]
            if acc in cache or (r["filingDate"] or "") < since or fetched >= max_new:
                continue
            base = edgar.archive_url(f["cik"], acc)
            rec = {"fund": f["id"], "form": r["form"], "filed": r["filingDate"], "acc": acc,
                   "issuer": "", "issuer_cik": "", "cusip": "", "pct": None, "shares": None, "event": ""}
            try:
                hdr = edgar.get(base + f"{acc}-index-headers.html")
                if hdr.status_code == 200:
                    rec["issuer"], rec["issuer_cik"] = _subject(hdr.text)
                doc = r.get("primaryDocument") or ""
                if doc:
                    body = edgar.get(base + doc.split("/")[-1])
                    if body.status_code == 200:
                        parsed = parse_xml_schedule(body.content) if doc.endswith(".xml") else parse_text_schedule(body.text)
                        rec.update({k: v for k, v in parsed.items() if v not in (None, "")})
            except Exception:  # noqa: BLE001 - one bad filing must not stop the sweep
                pass
            cache[acc] = rec
            fetched += 1
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(json.dumps(cache, separators=(",", ":")), encoding="utf-8")
    return sorted(cache.values(), key=lambda x: x["filed"], reverse=True)
