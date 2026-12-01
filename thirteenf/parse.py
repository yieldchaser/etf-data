"""13F information tables -> one uniform row schema, from bulk data sets or single XML filings.

Row schema (raw, one per information-table line):
    accession, cik, period, filed, form, amend_type, manager,
    issuer, title, cusip, value_usd, shares, sh_type ('SH' | 'PRN'), put_call ('' | 'CALL' | 'PUT')

Filing schema (one per filing):
    accession, cik, period, filed, form, amend_type, manager, entries, value_total_usd
"""
from __future__ import annotations

import io
import re
import zipfile
from pathlib import Path
from xml.etree import ElementTree as ET

import pandas as pd

# Filings made on or after this date report values in whole dollars; earlier ones in thousands.
DOLLAR_UNITS_FROM = "2023-01-03"
ROW_COLS = ["accession", "cik", "period", "filed", "form", "amend_type", "manager",
            "issuer", "title", "cusip", "value_usd", "shares", "sh_type", "put_call"]
FILING_COLS = ["accession", "cik", "period", "filed", "form", "amend_type", "manager",
               "entries", "value_total_usd"]


def unit_multiplier(filed: str) -> int:
    return 1 if str(filed) >= DOLLAR_UNITS_FROM else 1000


_MONTHS = {m: i for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}


def norm_date(v) -> str:
    """'31-MAR-2026' | '03-31-2026' | '2026-03-31' -> '2026-03-31'."""
    s = str(v or "").strip().upper()
    m = re.match(r"(\d{1,2})-([A-Z]{3})-(\d{4})$", s)
    if m:
        return f"{m.group(3)}-{_MONTHS[m.group(2)]:02d}-{int(m.group(1)):02d}"
    m = re.match(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})$", s)
    if m:
        return f"{m.group(3)}-{int(m.group(1)):02d}-{int(m.group(2)):02d}"
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})", s)
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else ""


def norm_amend(is_amend, amend_type) -> str:
    """'' for an original filing, else 'RESTATEMENT' or 'NEW HOLDINGS'."""
    t = str(amend_type or "").strip().upper()
    if "NEW" in t:
        return "NEW HOLDINGS"
    if "RESTATE" in t:
        return "RESTATEMENT"
    return "RESTATEMENT" if str(is_amend or "").strip().upper() in ("Y", "TRUE", "1") else ""


def _clean_rows(df: pd.DataFrame) -> pd.DataFrame:
    df["cusip"] = df["cusip"].astype(str).str.strip().str.upper().str.zfill(9).str[:9]
    df["sh_type"] = df["sh_type"].astype(str).str.strip().str.upper().replace({"": "SH", "NAN": "SH"})
    pc = df["put_call"].fillna("").astype(str).str.strip().str.upper()
    df["put_call"] = pc.where(pc.isin(["CALL", "PUT"]), "")
    for c in ("value_usd", "shares"):
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0)
    df["issuer"] = df["issuer"].fillna("").astype(str).str.strip()
    df["title"] = df["title"].fillna("").astype(str).str.strip()
    return df


# ── Bulk data sets ────────────────────────────────────────────────────────────
def _read_tsv(z: zipfile.ZipFile, stem: str, usecols=None) -> pd.DataFrame:
    name = next((n for n in z.namelist() if Path(n).stem.upper() == stem), None)
    if name is None:
        raise KeyError(f"{stem} missing from bulk set")
    with z.open(name) as f:
        df = pd.read_csv(io.TextIOWrapper(f, encoding="latin-1"), sep="\t", dtype=str,
                         quoting=3, on_bad_lines="skip", low_memory=False)
    df.columns = [c.strip().upper() for c in df.columns]
    if usecols:
        df = df[[c for c in usecols if c in df.columns]]
    return df


def read_bulk_filings(zip_path: Path) -> pd.DataFrame:
    """Every 13F-HR / 13F-HR/A filing in one bulk set (no holdings)."""
    with zipfile.ZipFile(zip_path) as z:
        sub = _read_tsv(z, "SUBMISSION")
        cov = _read_tsv(z, "COVERPAGE")
        summ = _read_tsv(z, "SUMMARYPAGE")
    df = sub.merge(cov, on="ACCESSION_NUMBER", how="left").merge(summ, on="ACCESSION_NUMBER", how="left")
    df = df[df["SUBMISSIONTYPE"].astype(str).str.upper().isin(["13F-HR", "13F-HR/A"])]
    out = pd.DataFrame({
        "accession": df["ACCESSION_NUMBER"].astype(str),
        "cik": pd.to_numeric(df["CIK"], errors="coerce").fillna(0).astype(int),
        "period": df.get("PERIODOFREPORT", df.get("REPORTCALENDARORQUARTER")).map(norm_date),
        "filed": df["FILING_DATE"].map(norm_date),
        "form": df["SUBMISSIONTYPE"].astype(str).str.upper(),
        "amend_type": [norm_amend(a, t) for a, t in zip(df.get("ISAMENDMENT", ""), df.get("AMENDMENTTYPE", ""))],
        "manager": df.get("FILINGMANAGER_NAME", "").fillna("").astype(str).str.strip(),
        "entries": pd.to_numeric(df.get("TABLEENTRYTOTAL"), errors="coerce"),
        "value_total_usd": pd.to_numeric(df.get("TABLEVALUETOTAL"), errors="coerce"),
    })
    out["value_total_usd"] = out["value_total_usd"] * out["filed"].map(unit_multiplier)
    return out.reset_index(drop=True)


def read_bulk_rows(zip_path: Path, accessions: set[str] | None = None) -> pd.DataFrame:
    """Information-table rows of a bulk set, optionally only for some accessions."""
    filings = read_bulk_filings(zip_path)
    if accessions is not None:
        filings = filings[filings["accession"].isin(accessions)]
    with zipfile.ZipFile(zip_path) as z:
        info = _read_tsv(z, "INFOTABLE", ["ACCESSION_NUMBER", "NAMEOFISSUER", "TITLEOFCLASS", "CUSIP",
                                          "VALUE", "SSHPRNAMT", "SSHPRNAMTTYPE", "PUTCALL"])
    info = info[info["ACCESSION_NUMBER"].isin(set(filings["accession"]))]
    df = info.rename(columns={"ACCESSION_NUMBER": "accession", "NAMEOFISSUER": "issuer", "TITLEOFCLASS": "title",
                              "CUSIP": "cusip", "VALUE": "value_usd", "SSHPRNAMT": "shares",
                              "SSHPRNAMTTYPE": "sh_type", "PUTCALL": "put_call"})
    for c in ("put_call", "sh_type"):
        if c not in df.columns:
            df[c] = ""
    df = df.merge(filings.drop(columns=["entries", "value_total_usd"]), on="accession", how="inner")
    df = _clean_rows(df)
    df["value_usd"] = df["value_usd"] * df["filed"].map(unit_multiplier)
    return df[ROW_COLS].reset_index(drop=True)


# ── Single filings (XML) ─────────────────────────────────────────────────────
def _strip_ns(root: ET.Element) -> ET.Element:
    for el in root.iter():
        if "}" in el.tag:
            el.tag = el.tag.split("}", 1)[1]
    return root


def _txt(el: ET.Element | None, path: str) -> str:
    if el is None:
        return ""
    found = el.find(path)
    return (found.text or "").strip() if found is not None and found.text else ""


def parse_primary_doc(xml_bytes: bytes) -> dict:
    """Cover page of a 13F filing: period, amendment type, manager, totals (values as reported)."""
    root = _strip_ns(ET.fromstring(xml_bytes))
    return {
        "period": norm_date(_txt(root, ".//periodOfReport") or _txt(root, ".//reportCalendarOrQuarter")),
        "amend_type": norm_amend(_txt(root, ".//isAmendment"), _txt(root, ".//amendmentType")),
        "manager": _txt(root, ".//filingManager/name"),
        "entries": pd.to_numeric(_txt(root, ".//tableEntryTotal") or None, errors="coerce"),
        "value_total": pd.to_numeric(_txt(root, ".//tableValueTotal") or None, errors="coerce"),
    }


def parse_info_table(xml_bytes: bytes) -> pd.DataFrame:
    """Information table XML -> raw rows (issuer..put_call), values as reported."""
    root = _strip_ns(ET.fromstring(xml_bytes))
    rows = []
    for it in root.iter("infoTable"):
        rows.append({
            "issuer": _txt(it, "nameOfIssuer"), "title": _txt(it, "titleOfClass"),
            "cusip": _txt(it, "cusip"), "value_usd": _txt(it, "value"),
            "shares": _txt(it, "shrsOrPrnAmt/sshPrnamt"), "sh_type": _txt(it, "shrsOrPrnAmt/sshPrnamtType"),
            "put_call": _txt(it, "putCall"),
        })
    df = pd.DataFrame(rows, columns=["issuer", "title", "cusip", "value_usd", "shares", "sh_type", "put_call"])
    return _clean_rows(df) if len(df) else df


def xml_filing(cik: int, accession: str, filed: str, form: str, primary: bytes, info: bytes) -> tuple[dict, pd.DataFrame]:
    """One filing from its two XML documents, values normalised to dollars and totals checked."""
    cover = parse_primary_doc(primary)
    rows = parse_info_table(info)
    mult = unit_multiplier(filed)
    filing = {"accession": accession, "cik": int(cik), "period": cover["period"], "filed": filed,
              "form": form, "amend_type": cover["amend_type"], "manager": cover["manager"],
              "entries": cover["entries"], "value_total_usd": (cover["value_total"] or 0) * mult}
    if len(rows):
        rows["value_usd"] = rows["value_usd"] * mult
        for k in ("accession", "cik", "period", "filed", "form", "amend_type", "manager"):
            rows[k] = filing[k]
        rows = rows[ROW_COLS]
    check_totals(filing, rows)
    return filing, rows


class TotalsMismatch(ValueError):
    pass


def check_totals(filing: dict, rows: pd.DataFrame, tol: float = 0.01) -> None:
    """The parsed rows must add up to the cover page's table value total (within tol)."""
    total = filing.get("value_total_usd") or 0
    if not total or rows is None or not len(rows):
        return
    got = float(rows["value_usd"].sum())
    # some filers report the cover total in the other unit; accept an exact 1000x as a cover typo
    if abs(got - total) <= tol * total or abs(got - total / 1000) <= tol * total / 1000 or abs(got - total * 1000) <= tol * total * 1000:
        return
    raise TotalsMismatch(f"{filing['accession']}: rows sum {got:,.0f} vs cover {total:,.0f}")


# ── Amendments ────────────────────────────────────────────────────────────────
def effective_filings(filings: pd.DataFrame) -> pd.DataFrame:
    """Which filings make up each (cik, period) book.

    The latest original-or-RESTATEMENT filing is the base; NEW HOLDINGS amendments filed on or
    after that base are added to it. Everything else is superseded. Vectorised: it runs over every
    13F filer for every quarter during the backfill.
    """
    if filings.empty:
        return filings.assign(role=pd.Series(dtype=str))
    f = filings.sort_values(["cik", "period", "filed", "accession"])
    bases = f[f["amend_type"] != "NEW HOLDINGS"].groupby(["cik", "period"], as_index=False).tail(1)
    bases = bases.assign(role="base")
    adds = f[f["amend_type"] == "NEW HOLDINGS"].merge(
        bases[["cik", "period", "filed"]].rename(columns={"filed": "base_filed"}), on=["cik", "period"])
    adds = adds[adds["filed"] >= adds["base_filed"]].drop(columns="base_filed").assign(role="add")
    return pd.concat([bases, adds], ignore_index=True)
