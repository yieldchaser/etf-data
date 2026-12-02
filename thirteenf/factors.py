"""Which factors and sectors dominate fund books, quarter by quarter (holdings-based, no prices).

For each factor ETF (MTUM momentum, VLUE value, QUAL quality, USMV low volatility, SIZE equal-
weighted size) and each quarter end, take the ETF's holdings on or before that date:

    exposure = share of the group's long book in stocks the factor ETF holds
    market   = share of the market (IWB, Russell 1000) in those same stocks
    tilt     = exposure / market        (> 1: the group leans into the factor; < 1: away from it)

The group book gives each fund equal say (average of fund weights), so one giant fund does not
decide its group's tilt. Factor ETF holdings come from data/factor_proxies (since 2013).
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

FACTORS = {"MTUM": "Momentum", "VLUE": "Value", "QUAL": "Quality", "USMV": "Low volatility", "SIZE": "Size (equal weight)"}
PROXIES = Path(__file__).resolve().parent.parent / "data" / "factor_proxies" / "all_factor_proxies.parquet"


def _norm(t: str) -> str:
    return str(t or "").upper().replace("/", ".").replace("-", ".").strip()


def load_proxies(path: Path = PROXIES) -> pd.DataFrame:
    d = pd.read_parquet(path, columns=["ETF_Ticker", "ticker", "weight", "Holdings_As_Of"])
    d["t"] = d["ticker"].map(_norm)
    d["asof"] = pd.to_datetime(d["Holdings_As_Of"]).dt.strftime("%Y-%m-%d")
    return d[["ETF_Ticker", "t", "weight", "asof"]]


def snapshot(prox: pd.DataFrame, etf: str, period: str) -> pd.Series:
    """Weights (summing to 1) of `etf` on the last holdings date on or before `period`."""
    e = prox[(prox["ETF_Ticker"] == etf) & (prox["asof"] <= period)]
    if e.empty:
        return pd.Series(dtype=float)
    s = e[e["asof"] == e["asof"].max()].groupby("t")["weight"].sum()
    s = s[s > 0]
    return s / s.sum() if s.sum() > 0 else s


def group_book(p: pd.DataFrame, ciks: set[int], period: str, ticker_of: dict[str, str]) -> pd.Series:
    """Equal-say group book: the average of each fund's long weights, keyed by ticker."""
    cur = p[(p["period"] == period) & p["cik"].isin(ciks) & (p["long_value"] > 0)]
    if cur.empty:
        return pd.Series(dtype=float)
    n = cur["cik"].nunique()
    cur = cur.assign(t=cur["key"].map(lambda k: _norm(ticker_of.get(k, ""))))
    s = cur[cur["t"] != ""].groupby("t")["weight"].sum() / n
    return s / s.sum() if s.sum() > 0 else s


MIN_COVERAGE = 0.30     # the part of a book inside the Russell 1000 (IWB) must be at least this large


def tilts(book: pd.Series, prox: pd.DataFrame, period: str) -> dict[str, float | None]:
    """Compare like with like: the book is renormalised to its stocks inside the Russell 1000 (IWB),
    so foreign listings, small caps and unmapped names do not dilute every factor equally."""
    mkt = snapshot(prox, "IWB", period)
    out = {}
    inside = book[book.index.isin(set(mkt.index))]
    if mkt.empty or book.empty or inside.sum() < MIN_COVERAGE * book.sum():
        return {etf: None for etf in FACTORS}
    book = inside / inside.sum()
    for etf in FACTORS:
        members = set(snapshot(prox, etf, period).index)
        if not members or book.empty or mkt.empty:
            out[etf] = None
            continue
        expo = float(book[book.index.isin(members)].sum())
        base = float(mkt[mkt.index.isin(members)].sum())
        out[etf] = round(expo / base, 3) if base > 0 else None
    return out


# one sector vocabulary (GICS names) whatever the source: iShares holdings, Yahoo, older Russell files
SECTOR_ALIASES = {
    "technology": "Information Technology", "information technology": "Information Technology",
    "healthcare": "Health Care", "health care": "Health Care",
    "consumer cyclical": "Consumer Discretionary", "consumer discretionary": "Consumer Discretionary", "retailing": "Consumer Discretionary",
    "consumer defensive": "Consumer Staples", "consumer staples": "Consumer Staples",
    "financial services": "Financials", "financials": "Financials", "financial": "Financials",
    "basic materials": "Materials", "materials": "Materials", "materials & processing": "Materials",
    "communication": "Communication Services", "communication services": "Communication Services",
    "telecommunications": "Communication Services", "telecommunication services": "Communication Services",
    "industrials": "Industrials", "producer durables": "Industrials",
    "energy": "Energy", "other energy": "Energy", "utilities": "Utilities", "real estate": "Real Estate",
}


def norm_sector(s: str | None) -> str:
    return SECTOR_ALIASES.get(str(s or "").strip().lower(), "")


def sector_seed(path: Path = PROXIES) -> dict[str, str]:
    """{ticker: GICS sector} from the factor ETF holdings (Russell 1000 and the five factor ETFs),
    each ticker's most recent classification."""
    if not path.exists():
        return {}
    d = pd.read_parquet(path, columns=["ticker", "sector", "Holdings_As_Of"])
    d = d.assign(t=d["ticker"].map(_norm), s=d["sector"].map(norm_sector))
    d = d[(d["t"] != "") & (d["s"] != "")].sort_values("Holdings_As_Of")
    return dict(zip(d["t"], d["s"]))       # later rows overwrite earlier ones


def sector_weights(book: pd.Series, sector_of: dict[str, str]) -> list[list]:
    if book.empty:
        return []
    s = book.groupby(book.index.map(lambda t: sector_of.get(t) or "Not classified")).sum().sort_values(ascending=False)
    return [[k, round(float(v), 4)] for k, v in s.items()]


def build(p: pd.DataFrame, selections: dict[str, set[int]], periods: list[str], ticker_of: dict[str, str],
          sector_of: dict[str, str], prox: pd.DataFrame | None = None) -> dict:
    """{selection: {periods, tilt: {etf: [..]}, dominant: [..], sectors: {period: [[sector, w]]}}}."""
    if prox is None:
        prox = load_proxies() if PROXIES.exists() else pd.DataFrame(columns=["ETF_Ticker", "t", "weight", "asof"])
    sector_by_t = {_norm(k): v for k, v in sector_of.items()}
    out = {"factors": FACTORS}
    for sel, ciks in selections.items():
        res = {"periods": [], "tilt": {e: [] for e in FACTORS}, "dominant": [], "sectors": {}}
        for q in periods:
            book = group_book(p, ciks, q, ticker_of)
            if book.empty:
                continue
            t = tilts(book, prox, q)
            res["periods"].append(q)
            for e in FACTORS:
                res["tilt"][e].append(t[e])
            valid = {e: v for e, v in t.items() if v}
            res["dominant"].append(max(valid, key=valid.get) if valid else None)   # the factor leaned into most
            res["sectors"][q] = sector_weights(book, sector_by_t)
        out[sel] = res
    return out
