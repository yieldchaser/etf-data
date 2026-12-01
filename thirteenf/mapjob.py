"""Map CUSIPs to tickers, most important first, within a time budget (OpenFIGI free tier is slow).

Priority: securities in fundamental tracked funds by value, then systematic funds, then the
all-filer breadth table by value. The cache is committed, so later runs only map new CUSIPs.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from . import securities
from .resolve import load_config

OUT = Path(__file__).resolve().parent.parent / "data" / "13f"
CACHE = OUT / "cusip_map.json"


def priority(recent_periods: int = 8) -> list[str]:
    cfg = load_config()
    systematic = {g for g, v in cfg["groups"].items() if v.get("systematic")}
    res = {r["cik"]: r["group"] for r in __import__("json").loads((OUT / "resolution.json").read_text()) if r.get("cik")}
    pos = pd.read_parquet(OUT / "positions.parquet")
    periods = sorted(pos["period"].unique())[-recent_periods:]
    pos = pos[pos["period"].isin(periods)]
    pos["value"] = pos[["long_value", "call_value", "put_value"]].sum(axis=1)
    pos["sys"] = pos["cik"].map(lambda c: res.get(c) in systematic)
    order = (pos.groupby(["sys", "cusip"])["value"].sum().reset_index()
             .sort_values(["sys", "value"], ascending=[True, False]))
    out = list(dict.fromkeys(order["cusip"]))
    br_path = OUT / "breadth.parquet"
    if br_path.exists():
        br = pd.read_parquet(br_path)
        br = br[br["period"].isin(periods)].groupby("cusip")["long_value"].sum().sort_values(ascending=False)
        out += [c for c in br.index[:40000] if c not in set(out)]
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--budget", type=float, default=2400, help="seconds to spend mapping")
    a = ap.parse_args()
    todo = priority()
    before = len(securities.load(CACHE))
    # 1) exact CUSIP -> symbol from SEC fails-to-deliver files, then exact-name matches (both instant)
    import os
    if os.environ.get("SEC_USER_AGENT"):
        try:
            cache0 = securities.load(CACHE)
            ftd = securities.ftd_symbols()
            n = securities.ftd_fill(cache0, todo, ftd)
            securities.save(CACHE, cache0)
            print(f"fails-to-deliver symbols: {len(ftd):,} CUSIPs known, {n:,} filled")
        except Exception as exc:  # noqa: BLE001
            print(f"fails-to-deliver fill skipped: {exc}")
        try:
            from . import edgar
            j = edgar.get_json("https://www.sec.gov/files/company_tickers_exchange.json")
            pos = pd.read_parquet(OUT / "positions.parquet", columns=["cusip", "issuer", "title", "long_value", "prn_value"])
            shares = pos[(pos["prn_value"] <= 0) & ~pos["title"].fillna("").str.upper().str.contains(
                r"NOTE|BOND|DEB|%|WARR|\bWT\b|RIGHT|PFD|PREF|\bUNIT", regex=True)]
            issuers = dict(zip(shares["cusip"], shares["issuer"]))
            cache0 = securities.load(CACHE)
            n = securities.name_fallback(cache0, issuers, j["data"]) if j else 0
            securities.save(CACHE, cache0)
            print(f"name fallback filled {n} CUSIPs")
        except Exception as exc:  # noqa: BLE001
            print(f"name fallback skipped: {exc}")
    # 2) OpenFIGI for the rest, most important first (it also overrides name matches it can resolve)
    cache = securities.map_cusips(todo, CACHE, budget_s=a.budget)
    hits = sum(1 for v in cache.values() if v)
    print(f"cusip map: {before} -> {len(cache)} entries ({hits} with a ticker); {len(todo)} prioritised")


if __name__ == "__main__":
    main()
