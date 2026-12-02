"""Daily sync: pick up new 13F filings and 13D/13G stakes of tracked funds, then rebuild the page data.

    python -m thirteenf.sync           (exit code 0; prints what changed)

For each tracked fund the submissions JSON is checked for 13F-HR / 13F-HR/A accessions that are
not yet in data/13f/filers.parquet. When a fund has new filings, every filing for the affected
quarters is (re)read from its XML so restatements and NEW HOLDINGS amendments resolve exactly as
in the bulk backfill.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

from . import edgar, stakes
from .backfill import OUT, trim_systematic
from .normalize import fund_books, positions
from .parse import TotalsMismatch, xml_filing
from .resolve import load_config

FORMS_13F = ("13F-HR", "13F-HR/A")
FIRST_PERIOD = "2017-12-31"     # history starts here (the bulk backfill); older filings are never fetched
MAX_NEW = 400                   # per run; the newest filings first, the rest on later runs


def wanted(r: dict, known: set[str]) -> bool:
    """A 13F filing not yet stored whose report period is inside the tracked history."""
    if r["accessionNumber"] in known:
        return False
    period = r.get("reportDate") or ""
    return period >= FIRST_PERIOD if period else (r.get("filingDate") or "") >= "2018-01-01"


def _filing_docs(cik: int, acc: str) -> tuple[bytes | None, bytes | None]:
    idx = edgar.get_json(edgar.archive_url(cik, acc, "index.json"))
    if not idx:
        return None, None
    names = [i["name"] for i in idx.get("directory", {}).get("item", [])]
    xmls = [n for n in names if n.lower().endswith(".xml")]
    primary = next((n for n in xmls if n.lower() == "primary_doc.xml"), None)
    info = next((n for n in xmls if n != primary and "info" in n.lower()), None) or next((n for n in xmls if n != primary), None)
    if not primary or not info:
        return None, None
    p = edgar.get(edgar.archive_url(cik, acc, primary)).content
    i = edgar.get(edgar.archive_url(cik, acc, info)).content
    return p, i


def tracked_funds() -> list[dict]:
    res = json.loads((OUT / "resolution.json").read_text(encoding="utf-8"))
    cfg = {f["id"]: f for f in load_config()["funds"]}
    out = [{**cfg.get(r["id"], {}), **r} for r in res if r.get("cik") and r["status"] in ("pinned", "resolved", "resolved-ambiguous")]
    picks = OUT / "scout_picks.json"
    if picks.exists():
        known = {f["cik"] for f in out}
        for p in json.loads(picks.read_text(encoding="utf-8")):
            if p["cik"] not in known:
                out.append({"id": f"scout-{p['cik']}", "name": p["name"], "group": p.get("group", "scout"), "cik": p["cik"], "status": "resolved"})
    return out


def run() -> dict:
    filers = pd.read_parquet(OUT / "filers.parquet")
    pos = pd.read_parquet(OUT / "positions.parquet")
    known = set(filers["accession"])
    funds = tracked_funds()
    new_filings, touched = [], set()
    for f in funds:
        sub = edgar.submissions(f["cik"])
        if not sub:
            continue
        new_filings += [(f, r) for r in edgar.filing_rows(sub, FORMS_13F) if wanted(r, known)]
    if not new_filings:
        print("13F sync: no new filings")
    new_filings.sort(key=lambda fr: fr[1].get("filingDate") or "", reverse=True)
    if len(new_filings) > MAX_NEW:
        print(f"  {len(new_filings)} new filings; reading the newest {MAX_NEW} now, the rest on later runs")
        new_filings = new_filings[:MAX_NEW]
    for f, r in new_filings:
        try:        # one unreadable filing must not stop the run
            prim, info = _filing_docs(f["cik"], r["accessionNumber"])
            if prim is None:
                print(f"  skip {f['name']} {r['accessionNumber']}: no XML documents")
                continue
            filing, rows = xml_filing(f["cik"], r["accessionNumber"], r["filingDate"], r["form"], prim, info)
        except TotalsMismatch as exc:
            print(f"  WARNING {f['name']}: {exc}")
            continue
        except Exception as exc:  # noqa: BLE001 - network or format problem with this one filing
            print(f"  skip {f['name']} {r['accessionNumber']}: {exc}")
            continue
        filing["manager"] = filing["manager"] or f.get("sec_name", "")
        filers = pd.concat([filers, pd.DataFrame([filing])], ignore_index=True)
        touched.add((f["cik"], filing["period"]))
        (OUT / "rows_cache").mkdir(exist_ok=True)
        rows.to_parquet(OUT / "rows_cache" / f"{r['accessionNumber']}.parquet", index=False)
        print(f"  new {f['name']}: {filing['period']} {filing['form']} {filing['amend_type'] or 'original'} ({len(rows)} lines)")
    if touched:
        # every filing for a touched quarter, so amendments combine correctly
        parts = []
        for cik, period in touched:
            accs = filers[(filers["cik"] == cik) & (filers["period"] == period)]
            for acc, filed, form in zip(accs["accession"], accs["filed"], accs["form"]):
                cache = OUT / "rows_cache" / f"{acc}.parquet"
                if not cache.exists():
                    try:
                        prim, info = _filing_docs(cik, acc)
                        if prim is None:
                            continue
                        _, rows = xml_filing(cik, acc, filed, form, prim, info)
                    except Exception as exc:  # noqa: BLE001
                        print(f"  skip {acc}: {exc}")
                        continue
                    rows.to_parquet(cache, index=False)
                parts.append(pd.read_parquet(cache))
        rows = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
        newpos = positions(rows, filers[filers["accession"].isin(set(rows["accession"]))]) if len(rows) else pd.DataFrame()
        keep = ~pos.set_index(["cik", "period"]).index.isin(list(touched))
        books = pd.read_parquet(OUT / "books.parquet")
        bkeep = ~books.set_index(["cik", "period"]).index.isin(list(touched))
        books = pd.concat([books[bkeep], fund_books(newpos)], ignore_index=True)
        cfg = load_config()
        systematic = {g for g, v in cfg["groups"].items() if v.get("systematic")}
        newpos = trim_systematic(newpos, {f["cik"] for f in funds if f.get("group") in systematic})
        pos = pd.concat([pos[keep], newpos], ignore_index=True)
        pos.to_parquet(OUT / "positions.parquet", index=False, compression="zstd")
        books.to_parquet(OUT / "books.parquet", index=False)
        filers.drop_duplicates("accession", keep="last").to_parquet(OUT / "filers.parquet", index=False)
    st = stakes.collect([f for f in funds if f.get("group") != "scout"], OUT / "stakes.json")
    summary = {"new_13f": len(new_filings), "quarters_updated": len(touched), "stakes": len(st)}
    print(json.dumps(summary))
    return summary


if __name__ == "__main__":
    run()
    sys.exit(0)
