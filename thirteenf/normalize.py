"""Raw information-table rows -> positions per (fund, quarter, security), options kept apart.

13F reports an option line at the value of the UNDERLYING shares, not the premium, so calls
and puts never enter the long book or its weights. Principal-amount lines (convertible notes,
bonds) are kept as `prn_value` and also stay out of the long book.
"""
from __future__ import annotations

import pandas as pd

from .parse import effective_filings

POS_COLS = ["cik", "period", "filed", "cusip", "issuer", "title",
            "long_value", "long_shares", "call_value", "call_shares", "put_value", "put_shares", "prn_value"]


def positions(rows: pd.DataFrame, filings: pd.DataFrame) -> pd.DataFrame:
    """Aggregate the effective filings' rows into one line per (cik, period, cusip)."""
    eff = effective_filings(filings)
    if eff.empty or rows.empty:
        return pd.DataFrame(columns=POS_COLS)
    r = rows[rows["accession"].isin(set(eff["accession"]))].copy()
    base_filed = eff[eff["role"] == "base"].set_index(["cik", "period"])["filed"]
    is_opt = r["put_call"] != ""
    is_prn = r["sh_type"] == "PRN"
    long_mask = ~is_opt & ~is_prn
    r["long_value"] = r["value_usd"].where(long_mask, 0.0)
    r["long_shares"] = r["shares"].where(long_mask, 0.0)
    r["call_value"] = r["value_usd"].where(r["put_call"] == "CALL", 0.0)
    r["call_shares"] = r["shares"].where(r["put_call"] == "CALL", 0.0)
    r["put_value"] = r["value_usd"].where(r["put_call"] == "PUT", 0.0)
    r["put_shares"] = r["shares"].where(r["put_call"] == "PUT", 0.0)
    r["prn_value"] = r["value_usd"].where(is_prn & ~is_opt, 0.0)
    num = ["long_value", "long_shares", "call_value", "call_shares", "put_value", "put_shares", "prn_value"]
    g = r.groupby(["cik", "period", "cusip"], as_index=False).agg(
        issuer=("issuer", "first"), title=("title", "first"), **{c: (c, "sum") for c in num})
    g["filed"] = [base_filed.get((c, p), "") for c, p in zip(g["cik"], g["period"])]
    return g[POS_COLS]


def fund_books(pos: pd.DataFrame) -> pd.DataFrame:
    """Per (cik, period): long book value, options notional, line counts."""
    if pos.empty:
        return pd.DataFrame(columns=["cik", "period", "filed", "long_value", "call_value", "put_value",
                                     "prn_value", "n_long"])
    g = pos.groupby(["cik", "period"], as_index=False).agg(
        filed=("filed", "first"), long_value=("long_value", "sum"), call_value=("call_value", "sum"),
        put_value=("put_value", "sum"), prn_value=("prn_value", "sum"),
        n_long=("long_value", lambda s: int((s > 0).sum())))
    return g


def with_weights(pos: pd.DataFrame) -> pd.DataFrame:
    """Add long weight (share of the fund's long book) and rank inside the fund."""
    p = pos.copy()
    tot = p.groupby(["cik", "period"])["long_value"].transform("sum")
    p["weight"] = (p["long_value"] / tot.where(tot > 0)).fillna(0.0)
    p["rank"] = (p.groupby(["cik", "period"])["long_value"].rank(ascending=False, method="first")
                 .where(p["long_value"] > 0)).astype("Int64")
    return p
