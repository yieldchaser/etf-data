"""13F signals: consensus per quarter and fund group, fund metrics, steady trends, overlap.

Everything here is pure pandas over the committed parquet files, so it is fast and testable.

Consensus score (0-100), with its parts shown on the page:
    breadth  40%  how many selected funds hold it (percentile rank inside the quarter)
    size     30%  average portfolio weight among holders (percentile rank)
    buying   30%  net buyers: new + added - trimmed - exited (percentile rank)
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from .changes import classify, split_factor

W_BREADTH, W_SIZE, W_BUYING = 0.40, 0.30, 0.30
TOP10 = 10


def keyed_positions(pos: pd.DataFrame, keys: dict[str, str]) -> pd.DataFrame:
    """Merge share classes (cusip -> key) and drop the OTHER remainder lines."""
    p = pos[pos["cusip"] != "OTHER"].copy()
    p["key"] = p["cusip"].map(lambda c: keys.get(c, c))
    num = ["long_value", "long_shares", "call_value", "call_shares", "put_value", "put_shares"]
    return p.groupby(["cik", "period", "key"], as_index=False).agg(
        filed=("filed", "max"), issuer=("issuer", "first"), **{c: (c, "sum") for c in num})


def add_weights(kp: pd.DataFrame, books: pd.DataFrame) -> pd.DataFrame:
    """Weight = long value / the fund's exact long-book total (books keeps totals before trimming)."""
    tot = books.set_index(["cik", "period"])["long_value"]
    p = kp.copy()
    denom = pd.Series([tot.get((c, q), np.nan) for c, q in zip(p["cik"], p["period"])], index=p.index)
    p["weight"] = (p["long_value"] / denom.where(denom > 0)).fillna(0.0)
    p["rank"] = p.groupby(["cik", "period"])["long_value"].rank(ascending=False, method="first")
    p.loc[p["long_value"] <= 0, "rank"] = np.nan
    return p


def fund_actions(p: pd.DataFrame, splits: dict[str, list] | None = None,
                 ticker_of: dict[str, str] | None = None) -> pd.DataFrame:
    """Per fund, each filed quarter vs its previous filed quarter: action per security (long book)."""
    splits, ticker_of = splits or {}, ticker_of or {}
    out = []
    for cik, g in p.groupby("cik"):
        periods = sorted(g["period"].unique())
        by = {q: d.set_index("key") for q, d in g.groupby("period")}
        for prev, cur in zip(periods, periods[1:]):
            a, b = by[prev], by[cur]
            keys = set(a.index[a["long_shares"] > 0]) | set(b.index[b["long_shares"] > 0])
            for k in keys:
                ps = float(a["long_shares"].get(k, 0.0) or 0.0)
                cs = float(b["long_shares"].get(k, 0.0) or 0.0)
                act, chg = classify(ps, cs, split_factor(splits.get(ticker_of.get(k, ""), []), prev, cur))
                if act:
                    out.append((cik, cur, k, act, chg, float(b["weight"].get(k, 0.0) or 0.0),
                                float(a["weight"].get(k, 0.0) or 0.0)))
    return pd.DataFrame(out, columns=["cik", "period", "key", "action", "share_chg", "weight", "prev_weight"])


def _pct(s: pd.Series) -> pd.Series:
    return s.rank(pct=True, method="average") if len(s) else s


def consensus(p: pd.DataFrame, acts: pd.DataFrame, ciks: set[int], period: str) -> pd.DataFrame:
    """One row per security for the selected funds in one quarter."""
    cur = p[(p["period"] == period) & p["cik"].isin(ciks)]
    a = acts[(acts["period"] == period) & acts["cik"].isin(ciks)]
    held = cur[cur["long_value"] > 0]
    if held.empty and a.empty:
        return pd.DataFrame()
    g = held.groupby("key").agg(holders=("cik", "nunique"), avg_weight=("weight", "mean"),
                                max_weight=("weight", "max"), value=("long_value", "sum"),
                                shares=("long_shares", "sum"),
                                top10=("rank", lambda r: int((r <= TOP10).sum())))
    idx = held.groupby("key")["weight"].idxmax()
    g["max_cik"] = held.loc[idx.values, "cik"].values if len(idx) else []
    opt = cur.groupby("key").agg(call_value=("call_value", "sum"), put_value=("put_value", "sum"),
                                 call_funds=("call_value", lambda s: int((s > 0).sum())),
                                 put_funds=("put_value", lambda s: int((s > 0).sum())))
    cnt = a.pivot_table(index="key", columns="action", values="cik", aggfunc="count", fill_value=0)
    for c in ("NEW", "ADD", "TRIM", "EXIT", "HOLD"):
        if c not in cnt.columns:
            cnt[c] = 0
    dw = a[a["action"].isin(["NEW", "ADD", "TRIM", "HOLD"])].assign(d=lambda d: d["weight"] - d["prev_weight"])
    dw = dw.groupby("key")["d"].mean().rename("avg_weight_chg")
    df = g.join(opt, how="outer").join(cnt[["NEW", "ADD", "TRIM", "EXIT", "HOLD"]], how="outer").join(dw, how="left")
    df = df.fillna({"holders": 0, "avg_weight": 0.0, "max_weight": 0.0, "value": 0.0, "shares": 0.0, "top10": 0,
                    "call_value": 0.0, "put_value": 0.0, "call_funds": 0, "put_funds": 0,
                    "NEW": 0, "ADD": 0, "TRIM": 0, "EXIT": 0, "HOLD": 0, "avg_weight_chg": 0.0})
    df = df.rename(columns={"NEW": "new", "ADD": "added", "TRIM": "trimmed", "EXIT": "exited", "HOLD": "held"})
    df["holders_prev"] = df["holders"] - df["new"] + df["exited"]
    df["net_buyers"] = df["new"] + df["added"] - df["trimmed"] - df["exited"]
    ranked = df[df["holders"] > 0]
    df["s_breadth"] = _pct(ranked["holders"]).reindex(df.index).fillna(0.0)
    df["s_size"] = _pct(ranked["avg_weight"]).reindex(df.index).fillna(0.0)
    df["s_buying"] = _pct(df["net_buyers"]).fillna(0.0)
    df["score"] = 100 * (W_BREADTH * df["s_breadth"] + W_SIZE * df["s_size"] + W_BUYING * df["s_buying"])
    df["reported_price"] = (df["value"] / df["shares"].where(df["shares"] > 0)).round(4)
    df["period"] = period
    return df.reset_index().sort_values("score", ascending=False)


def fund_metrics(p: pd.DataFrame, books: pd.DataFrame, acts: pd.DataFrame) -> pd.DataFrame:
    """Per (fund, quarter): size, concentration, turnover, options share, copyability."""
    rows = []
    bk = books.set_index(["cik", "period"])
    for (cik, q), g in p.groupby(["cik", "period"]):
        w = g.loc[g["long_value"] > 0, "weight"].sort_values(ascending=False)
        b = bk.loc[(cik, q)] if (cik, q) in bk.index else None
        long_v = float(b["long_value"]) if b is not None else float(g["long_value"].sum())
        opt_v = float(b["call_value"] + b["put_value"]) if b is not None else float(g[["call_value", "put_value"]].sum().sum())
        rows.append({"cik": cik, "period": q, "filed": g["filed"].max(), "value": long_v,
                     "value_all": long_v + opt_v, "call_value": float(b["call_value"]) if b is not None else 0.0,
                     "put_value": float(b["put_value"]) if b is not None else 0.0,
                     "positions": int(b["n_long"]) if b is not None else int((g["long_value"] > 0).sum()),
                     "top10": float(w.head(TOP10).sum()),
                     "eff_n": float(1 / (w ** 2).sum()) if len(w) else 0.0,
                     "options_share": opt_v / (long_v + opt_v) if long_v + opt_v > 0 else 0.0})
    m = pd.DataFrame(rows)
    if acts.empty or m.empty:
        m["turnover"] = np.nan
        m["opened"] = m["closed"] = 0
        return m
    turn = acts.assign(d=(acts["weight"] - acts["prev_weight"]).abs()).groupby(["cik", "period"])["d"].sum() / 2
    opened = acts[acts["action"] == "NEW"].groupby(["cik", "period"]).size()
    closed = acts[acts["action"] == "EXIT"].groupby(["cik", "period"]).size()
    key = list(zip(m["cik"], m["period"]))
    m["turnover"] = [turn.get(k, np.nan) for k in key]
    m["opened"] = [int(opened.get(k, 0)) for k in key]
    m["closed"] = [int(closed.get(k, 0)) for k in key]
    return m


def copyability(p: pd.DataFrame, acts: pd.DataFrame, horizon: int = 4) -> dict[int, float]:
    """Share of positions opened that the fund still held `horizon` filed quarters later."""
    out = {}
    for cik, g in acts[acts["action"] == "NEW"].groupby("cik"):
        periods = sorted(p.loc[p["cik"] == cik, "period"].unique())
        held = {q: set(d.loc[d["long_value"] > 0, "key"]) for q, d in p[p["cik"] == cik].groupby("period")}
        ok = tot = 0
        for _, r in g.iterrows():
            i = periods.index(r["period"])
            if i + horizon < len(periods):
                tot += 1
                ok += r["key"] in held[periods[i + horizon]]
        if tot:
            out[int(cik)] = ok / tot
    return out


def overlap(p: pd.DataFrame, period: str, ciks: list[int]) -> pd.DataFrame:
    """Weight overlap between funds' long books: sum over shared names of min(w_a, w_b)."""
    cur = p[(p["period"] == period) & p["cik"].isin(ciks) & (p["long_value"] > 0)]
    m = cur.pivot_table(index="key", columns="cik", values="weight", aggfunc="sum", fill_value=0.0)
    cols = list(m.columns)
    a = m.values
    res = np.zeros((len(cols), len(cols)))
    for i in range(len(cols)):
        res[i] = np.minimum(a[:, [i]], a).sum(axis=0)
    return pd.DataFrame(res, index=cols, columns=cols)


def steady(rank_hist: pd.DataFrame, periods: list[str], top: int = 150) -> tuple[list[str], list[str]]:
    """Keys whose consensus rank improved (worsened) in >= n-2 of the last n steps, at most one step against."""
    if len(periods) < 4:
        return [], []
    r = rank_hist.reindex(columns=periods)
    d = r.diff(axis=1).iloc[:, 1:]
    full = r.notna().all(axis=1)
    better, worse = (d < 0).sum(axis=1), (d > 0).sum(axis=1)
    n = len(periods) - 1
    rising = r.index[full & (better >= n - 1) & (worse <= 1) & (r[periods[-1]] <= top) & (r[periods[0]] > r[periods[-1]])]
    falling = r.index[full & (worse >= n - 1) & (better <= 1) & (r[periods[0]] <= top) & (r[periods[-1]] > r[periods[0]])]
    return list(rising), list(falling)
