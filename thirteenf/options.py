"""What reported options say: hedges vs directional bets.

13F option lines carry only the value of the underlying shares (no strike, expiry or premium), and
a put can be a bearish bet or insurance on shares the fund owns. The fund's own book in the same
quarter resolves most of that ambiguity:

    put  on an ETF / index fund                  -> index hedge        (portfolio protection)
    put  on a stock the fund also holds long      -> protective put     (insurance on a position)
    put  on a stock it does not hold              -> bearish put        (directional)
    call on a stock it also holds long            -> call overlay       (adds to an existing long)
    call on a stock / ETF it does not hold        -> bullish call       (directional)

Market-level readings use fundamental funds only (systematic books hold options as inventory):
    hedge ratio          index-hedge notional / long books
    directional P/C      bearish-put notional / bullish-call notional
All figures are notional (underlying value), so they show direction and scale of intent, not
delta-adjusted exposure.
"""
from __future__ import annotations

import pandas as pd

KINDS = ["index_hedge", "protective_put", "bearish_put", "call_overlay", "bullish_call"]


def classify(p: pd.DataFrame, is_fund: dict[str, bool]) -> pd.DataFrame:
    """One row per option holding (cik, period, key) with its kind and notional."""
    o = p[(p["call_value"] > 0) | (p["put_value"] > 0)].copy()
    if o.empty:
        return pd.DataFrame(columns=["cik", "period", "key", "kind", "notional"])
    fund = o["key"].map(lambda k: bool(is_fund.get(k)))
    long_ = o["long_value"] > 0
    puts = o[o["put_value"] > 0].assign(notional=lambda d: d["put_value"])
    puts["kind"] = "bearish_put"
    puts.loc[long_[puts.index], "kind"] = "protective_put"
    puts.loc[fund[puts.index], "kind"] = "index_hedge"
    calls = o[o["call_value"] > 0].assign(notional=lambda d: d["call_value"])
    calls["kind"] = "bullish_call"
    calls.loc[long_[calls.index], "kind"] = "call_overlay"
    return pd.concat([puts, calls])[["cik", "period", "key", "kind", "notional"]]


def market_series(opts: pd.DataFrame, books: pd.DataFrame, ciks: set[int], periods: list[str]) -> dict:
    """Per quarter: notional by kind, hedge ratio and directional put/call for the given funds."""
    o = opts[opts["cik"].isin(ciks)]
    b = books[books["cik"].isin(ciks)].groupby("period")["long_value"].sum()
    k = o.groupby(["period", "kind"])["notional"].sum().unstack(fill_value=0.0)
    out = {"periods": [], "long": [], "hedge_ratio": [], "dir_pc": [], "funds_hedging": [], **{x: [] for x in KINDS}}
    hedgers = o[o["kind"] == "index_hedge"].groupby("period")["cik"].nunique()
    for q in periods:
        if q not in b.index or b[q] <= 0:
            continue
        row = k.loc[q] if q in k.index else pd.Series(dtype=float)
        get = lambda c: float(row.get(c, 0.0))  # noqa: E731
        out["periods"].append(q)
        out["long"].append(round(float(b[q]), 0))
        for x in KINDS:
            out[x].append(round(get(x), 0))
        out["hedge_ratio"].append(round(get("index_hedge") / float(b[q]), 4))
        out["dir_pc"].append(round(get("bearish_put") / get("bullish_call"), 3) if get("bullish_call") > 0 else None)
        out["funds_hedging"].append(int(hedgers.get(q, 0)))
    return out


def stock_views(opts: pd.DataFrame, ciks: set[int], period: str, n: int = 25) -> dict:
    """Stocks most often bet against via puts, and bet on via calls, by funds that do not own them."""
    o = opts[(opts["period"] == period) & opts["cik"].isin(ciks)]

    def top(kind):
        d = o[o["kind"] == kind].groupby("key").agg(funds=("cik", "nunique"), notional=("notional", "sum"))
        d = d.sort_values(["funds", "notional"], ascending=False).head(n)
        return [[k, int(r.funds), round(float(r.notional), 0)] for k, r in d.iterrows()]

    hedgers = o[o["kind"].isin(["index_hedge", "protective_put"])].groupby("cik")["notional"].sum().sort_values(ascending=False)
    return {"bearish": top("bearish_put"), "bullish": top("bullish_call"), "protective": top("protective_put"),
            "hedgers": [[int(c), round(float(v), 0)] for c, v in hedgers.head(n).items()]}
