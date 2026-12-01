"""Fund names -> SEC CIKs, checked against the full 13F filer list from the bulk data sets.

Name search on EDGAR is unreliable ("Jump Trading" or "Marshall Wace" hit entities that never
file a 13F), so a fund resolves only to a CIK that actually filed 13F-HR, whose filer name
contains every word in `match`. Ambiguous and unmatched funds are reported, never guessed silently.
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd
import yaml

CONFIG = Path(__file__).resolve().parent.parent / "config" / "13f_funds.yaml"


def load_config(path: Path = CONFIG) -> dict:
    cfg = yaml.safe_load(path.read_text(encoding="utf-8"))
    for f in cfg["funds"]:
        f.setdefault("status", "active")
        f.setdefault("people", "")
        f["match"] = [str(m).upper() for m in f.get("match", [])]
    return cfg


def _tokens(name: str) -> set[str]:
    return set(re.sub(r"[^A-Z0-9 ]", " ", str(name).upper().replace("&", " ")).split())


def candidates(filers: pd.DataFrame, words: list[str]) -> pd.DataFrame:
    """Filers whose name contains all `words`, one row per CIK with its filing footprint."""
    names = filers[["cik", "manager"]].drop_duplicates()
    hit = names[names["manager"].map(lambda n: set(words) <= _tokens(n))]
    if hit.empty:
        return pd.DataFrame(columns=["cik", "manager", "quarters", "last_filed", "last_value"])
    f = filers[filers["cik"].isin(set(hit["cik"]))].sort_values("filed")
    g = f.groupby("cik").agg(manager=("manager", "last"), quarters=("period", "nunique"),
                             last_filed=("filed", "max"), last_value=("value_total_usd", "last"))
    return g.reset_index().sort_values(["last_filed", "last_value"], ascending=False)


def resolve(cfg: dict, filers: pd.DataFrame) -> tuple[list[dict], list[dict]]:
    """Return (resolved funds with cik, report rows). Pinned CIKs are verified to have filed."""
    filed_ciks = set(filers["cik"].unique())
    resolved, report = [], []
    for f in cfg["funds"]:
        row = {"id": f["id"], "name": f["name"], "group": f["group"]}
        if f.get("cik"):
            cik = int(f["cik"])
            mgr = filers.loc[filers["cik"] == cik, "manager"]
            ok = cik in filed_ciks
            row.update(status="pinned" if ok else "pinned-no-13f", cik=cik,
                       sec_name=mgr.iloc[-1] if len(mgr) else "")
            if ok:
                resolved.append({**f, "cik": cik, "sec_name": row["sec_name"]})
            report.append(row)
            continue
        c = candidates(filers, f["match"])
        if c.empty:
            row.update(status="no-13f-filer", cik=None, sec_name="")
            report.append(row)
            continue
        # The most recently active, largest filer wins; others are listed for review.
        best = c.iloc[0]
        row.update(status="resolved" if len(c) == 1 else "resolved-ambiguous", cik=int(best["cik"]),
                   sec_name=best["manager"],
                   others=[{"cik": int(r.cik), "name": r.manager, "last_filed": r.last_filed}
                           for r in c.iloc[1:6].itertuples()])
        resolved.append({**f, "cik": int(best["cik"]), "sec_name": best["manager"]})
        report.append(row)
    return resolved, report
