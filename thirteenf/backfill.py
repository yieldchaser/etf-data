"""History from the SEC Form 13F bulk data sets (every filer, every quarter since 2018).

    python -m thirteenf.backfill --since 2018-01-01 --cache /tmp/13f_bulk

Pass 1 reads every set's filing tables (cheap) -> all-filer index, CIK resolution, effective filings.
Pass 2 reads every set's information table once and writes:
    data/13f/positions.parquet      tracked funds, one line per (cik, period, cusip), options apart
    data/13f/breadth.parquet        all filers, per (period, cusip): holders, long / call / put value
    data/13f/scout_rows.parquet     concentrated filers' long books (Fund Scout candidates)
    data/13f/filers.parquet         every 13F filing (cover + totals)
    data/13f/resolution.json        how each configured fund resolved
"""
from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import pandas as pd

from . import edgar
from .normalize import positions
from .parse import effective_filings, read_bulk_filings, read_bulk_rows
from .resolve import load_config, resolve

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "13f"
LIST_PAGE = "https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets"

# Fund Scout candidate screen (kept loose here; scout.py applies the full rules)
SCOUT_MIN_VALUE, SCOUT_MAX_VALUE = 75e6, 60e9
SCOUT_MIN_POS, SCOUT_MAX_POS = 6, 200
SCOUT_TOP = 50                   # a candidate book's top lines are kept (concentrated books: ~all value)
SYSTEMATIC_TOP = 1500            # systematic books keep their largest lines + one OTHER remainder line


def trim_systematic(pos: pd.DataFrame, sys_ciks: set[int]) -> pd.DataFrame:
    """Keep each systematic book's largest lines; fold the rest into one OTHER line per book."""
    if pos.empty or not sys_ciks:
        return pos
    num = ["long_value", "long_shares", "call_value", "call_shares", "put_value", "put_shares", "prn_value"]
    s = pos[pos["cik"].isin(sys_ciks)].copy()
    s["_size"] = s[["long_value", "call_value", "put_value"]].sum(axis=1)
    s["_r"] = s.groupby(["cik", "period"])["_size"].rank(ascending=False, method="first")
    keep, rest = s[s["_r"] <= SYSTEMATIC_TOP], s[s["_r"] > SYSTEMATIC_TOP]
    other = rest.groupby(["cik", "period"], as_index=False).agg(filed=("filed", "first"), **{c: (c, "sum") for c in num})
    other = other.assign(cusip="OTHER", issuer="Other positions", title="")
    return pd.concat([pos[~pos["cik"].isin(sys_ciks)], keep.drop(columns=["_size", "_r"]), other],
                     ignore_index=True)


def list_sets() -> list[tuple[str, str]]:
    """[(url, end_date)] of all bulk sets on the SEC page, oldest first."""
    html = edgar.get(LIST_PAGE).text
    urls = sorted(set(re.findall(r'href="([^"]*form13f\.zip)"', html)))
    out = []
    for u in urls:
        full = u if u.startswith("http") else "https://www.sec.gov" + u
        name = full.rsplit("/", 1)[-1]
        m = re.match(r"(\d{2})([a-z]{3})(\d{4})-(\d{2})([a-z]{3})(\d{4})_form13f", name)
        if m:   # 01mar2026-31may2026_form13f.zip
            end = pd.Timestamp(f"{m.group(4)} {m.group(5)} {m.group(6)}").strftime("%Y-%m-%d")
        else:   # 2018q1_form13f.zip -> filings made in that calendar quarter
            q = re.match(r"(\d{4})q([1-4])_form13f", name)
            if not q:
                continue
            end = (pd.Period(f"{q.group(1)}Q{q.group(2)}", "Q").end_time).strftime("%Y-%m-%d")
        out.append((full, end))
    return sorted(out, key=lambda t: t[1])


def run(since: str, cache: Path, keep_zips: bool) -> dict:
    t0 = time.time()
    sets = [(u, e) for u, e in list_sets() if e >= since]
    print(f"{len(sets)} bulk sets since {since}")
    zips = []
    filers = []
    for url, end in sets:
        z = edgar.download(url, cache / url.rsplit("/", 1)[-1])
        zips.append(z)
        f = read_bulk_filings(z)
        filers.append(f)
        print(f"  pass1 {z.name}: {len(f):,} filings")
    filers = pd.concat(filers, ignore_index=True).drop_duplicates("accession")
    filers = filers[filers["period"] >= "2017-12-31"]
    OUT.mkdir(parents=True, exist_ok=True)
    filers.to_parquet(OUT / "filers.parquet", index=False)

    cfg = load_config()
    tracked, report = resolve(cfg, filers)
    picks = OUT / "scout_picks.json"
    if picks.exists():                                   # Fund Scout's picks are tracked like the core
        known = {f["cik"] for f in tracked}
        for p in json.loads(picks.read_text(encoding="utf-8")):
            if p["cik"] not in known:
                tracked.append({"id": f"scout-{p['cik']}", "name": p["name"], "group": p.get("group", "scout"), "cik": p["cik"]})
                report.append({"id": f"scout-{p['cik']}", "name": p["name"], "group": p.get("group", "scout"), "cik": p["cik"],
                               "status": "resolved", "sec_name": p["name"]})
    (OUT / "resolution.json").write_text(json.dumps(report, indent=1, default=str), encoding="utf-8")
    tracked_ciks = {f["cik"] for f in tracked}
    print(f"resolved {len(tracked)} of {len(cfg['funds'])} configured funds")

    eff = effective_filings(filers)
    eff_acc = set(eff["accession"])
    tracked_filings = filers[filers["cik"].isin(tracked_ciks)]

    pos_parts, breadth_parts, scout_parts = [], [], []
    for z in zips:
        rows = read_bulk_rows(z, eff_acc)
        if rows.empty:
            continue
        # tracked funds: full books (options and amendments resolved in normalize.positions)
        tr = rows[rows["cik"].isin(tracked_ciks)]
        if len(tr):
            pos_parts.append(positions(tr, tracked_filings[tracked_filings["accession"].isin(set(tr["accession"]))]))
        # all-filer breadth per (period, cusip)
        opt = rows["put_call"]
        long_ = (opt == "") & (rows["sh_type"] != "PRN")
        b = rows.assign(long_value=rows["value_usd"].where(long_, 0.0),
                        call_value=rows["value_usd"].where(opt == "CALL", 0.0),
                        put_value=rows["value_usd"].where(opt == "PUT", 0.0),
                        holder=rows["cik"].where(long_ & (rows["shares"] > 0)))
        breadth_parts.append(b.groupby(["period", "cusip"], as_index=False).agg(
            holders=("holder", "nunique"), long_value=("long_value", "sum"),
            call_value=("call_value", "sum"), put_value=("put_value", "sum")))
        # Fund Scout candidates: concentrated long books of plausible size
        lb = rows[long_].groupby(["cik", "period", "cusip"], as_index=False)["value_usd"].sum()
        per = lb.groupby(["cik", "period"])["value_usd"].agg(["sum", "count"])
        ok = per[(per["sum"].between(SCOUT_MIN_VALUE, SCOUT_MAX_VALUE)) &
                 (per["count"].between(SCOUT_MIN_POS, SCOUT_MAX_POS))].index
        sc = lb.set_index(["cik", "period"]).loc[lambda d: d.index.isin(ok)].reset_index()
        sc["_r"] = sc.groupby(["cik", "period"])["value_usd"].rank(ascending=False, method="first")
        tot = sc.groupby(["cik", "period"])["value_usd"].transform("sum")
        sc = sc.assign(book_value=tot)[sc["_r"] <= SCOUT_TOP].drop(columns="_r")
        scout_parts.append(sc)
        print(f"  pass2 {z.name}: {len(rows):,} rows · tracked {len(tr):,} · scout books {len(ok):,}")
        if not keep_zips:
            z.unlink(missing_ok=True)

    pos = pd.concat(pos_parts, ignore_index=True) if pos_parts else pd.DataFrame()
    # a (cik, period) can straddle two sets (late NEW HOLDINGS); re-aggregate
    if len(pos):
        num = ["long_value", "long_shares", "call_value", "call_shares", "put_value", "put_shares", "prn_value"]
        pos = pos.groupby(["cik", "period", "cusip"], as_index=False).agg(
            filed=("filed", "max"), issuer=("issuer", "first"), title=("title", "first"),
            **{c: (c, "sum") for c in num})
    from .normalize import fund_books
    fund_books(pos).to_parquet(OUT / "books.parquet", index=False)      # exact totals, before trimming
    systematic = {g for g, v in cfg["groups"].items() if v.get("systematic")}
    pos = trim_systematic(pos, {f["cik"] for f in tracked if f["group"] in systematic})
    pos.to_parquet(OUT / "positions.parquet", index=False, compression="zstd")
    br = pd.concat(breadth_parts, ignore_index=True).groupby(["period", "cusip"], as_index=False).sum(numeric_only=True)
    br["period"] = br["period"].astype("category")
    br.to_parquet(OUT / "breadth.parquet", index=False, compression="zstd")
    sc = pd.concat(scout_parts, ignore_index=True).drop_duplicates(["cik", "period", "cusip"])
    sc = sc.astype({"cik": "int32", "period": "category", "value_usd": "float32", "book_value": "float32"})
    sc.to_parquet(OUT / "scout_rows.parquet", index=False, compression="zstd")
    meta = {"since": since, "sets": len(sets), "filings": int(len(filers)), "tracked": len(tracked),
            "positions": int(len(pos)), "breadth_rows": int(len(br)), "scout_rows": int(len(sc)),
            "periods": sorted(filers["period"].unique().tolist())[-40:], "seconds": round(time.time() - t0)}
    (OUT / "backfill_meta.json").write_text(json.dumps(meta, indent=1), encoding="utf-8")
    print(json.dumps(meta))
    return meta


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2018-01-01")
    ap.add_argument("--cache", default="/tmp/13f_bulk")
    ap.add_argument("--keep-zips", action="store_true")
    a = ap.parse_args()
    run(a.since, Path(a.cache), a.keep_zips)


if __name__ == "__main__":
    main()
