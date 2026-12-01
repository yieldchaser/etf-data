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
    cache = securities.map_cusips(todo, CACHE, budget_s=a.budget)
    hits = sum(1 for v in cache.values() if v)
    print(f"cusip map: {before} -> {len(cache)} entries ({hits} with a ticker); {len(todo)} prioritised")


if __name__ == "__main__":
    main()
