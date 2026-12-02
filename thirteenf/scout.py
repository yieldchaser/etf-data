"""Manager screen: score every concentrated 13F filer on its reported holdings.

Eligibility (latest data):
    filed >= 8 of the last 12 quarters; long book $100M-$50B; top-10 >= 35% of the book;
    ETFs / funds <= 25% of the book.
Replication (13F books are known only at filing, so two versions):
    holdings return  quarter-end book held to the next quarter end   (skill, has look-ahead)
    copy return      book bought at the month-end after the filing and held to the month-end
                     after the next filing                              (what a follower gets)
Both are value-weighted over the book's priced names (a quarter needs >= 80% of the book priced).
Prices are monthly closes; names with no price history (often delisted) are left out, which
flatters returns a little; the page says so.

Regimes (calendar quarters, by period end):
    2018 Q4 sell-off · 2020 Q1 crash · 2020 Q2-2021 rally · 2022 bear · 2023-24 AI rally · 2025-26
Tags:
    consistent         beat SPY in >= 4 of 6 regimes and drawdown no worse than SPY's
    cycle-dependent    top-quintile excess in the 2020-21 rally and bottom-quintile in 2022
"""
from __future__ import annotations

import json
import math
from pathlib import Path

import numpy as np
import pandas as pd

from . import securities
from .names import clean

REGIMES = [("2018 Q4 sell-off", "2018-12-31", "2018-12-31"), ("2020 crash", "2020-03-31", "2020-03-31"),
           ("2020-21 rally", "2020-06-30", "2021-12-31"), ("2022 bear", "2022-03-31", "2022-12-31"),
           ("2023-24 AI rally", "2023-03-31", "2024-12-31"), ("2025-26", "2025-03-31", "2026-12-31")]
MIN_FILED, WINDOW = 8, 12
MIN_BOOK, MAX_BOOK = 100e6, 50e9
MIN_TOP10, MAX_FUNDS_SHARE = 0.35, 0.25
MIN_PRICED = 0.80
GIANT_BOOK, GIANT_TOP10 = 5e9, 0.70          # large concentrated portfolios: $5B+ in a handful of names


def giants(rows: pd.DataFrame, filers: pd.DataFrame, cmap: dict) -> pd.DataFrame:
    """Every filer whose latest long book is >= $5B with >= 70% in its top 10 (funds/ETFs excluded)."""
    r = rows.copy()
    r["period"] = r["period"].astype(str)
    last = r.groupby("cik")["period"].transform("max")
    newest = r["period"].max()
    r = r[(r["period"] == last) & (last >= str((pd.Timestamp(newest) - pd.Timedelta(days=200)).date()))]
    r = r[~r["cusip"].map(lambda c: securities.is_fund(cmap.get(c)))]
    g = r.assign(w=r["value_usd"] / r["book_value"]).groupby("cik").agg(
        period=("period", "first"), book=("book_value", "first"), top10=("w", lambda w: w.nlargest(10).sum()),
        top1=("w", "max"), lines=("cusip", "count"))
    g = g[(g["book"] >= GIANT_BOOK) & (g["top10"] >= GIANT_TOP10)]
    names = filers.sort_values("filed").groupby("cik").agg(manager=("manager", "last"), first_filed=("filed", "min"))
    g = g.join(names, how="left")
    from .names import is_manager
    return g[g["manager"].map(is_manager).astype(bool)]


def eligible(rows: pd.DataFrame, filers: pd.DataFrame, cmap: dict) -> pd.DataFrame:
    periods = sorted(rows["period"].astype(str).unique())[-WINDOW:]
    r = rows[rows["period"].astype(str).isin(periods)].copy()
    r["period"] = r["period"].astype(str)
    r["w"] = r["value_usd"] / r["book_value"]
    r["is_fund"] = r["cusip"].map(lambda c: securities.is_fund(cmap.get(c)))
    per = r.groupby(["cik", "period"]).agg(book=("book_value", "first"), top10=("w", lambda w: w.nlargest(10).sum()),
                                           funds_share=("w", lambda w: 0.0), n=("cusip", "count"))
    fs = r[r["is_fund"]].groupby(["cik", "period"])["w"].sum()
    per["funds_share"] = fs.reindex(per.index).fillna(0.0)
    last = per.reset_index().sort_values("period").groupby("cik").tail(1).set_index("cik")
    filed = per.reset_index().groupby("cik")["period"].nunique()
    ok = last[(filed.reindex(last.index) >= MIN_FILED) & last["book"].between(MIN_BOOK, MAX_BOOK)
              & (last["top10"] >= MIN_TOP10) & (last["funds_share"] <= MAX_FUNDS_SHARE)]
    names = filers.sort_values("filed").groupby("cik").agg(manager=("manager", "last"), first_filed=("filed", "min"))
    ok = ok.join(names, how="left")
    from .names import is_manager
    return ok[ok["manager"].map(is_manager).astype(bool)]


def monthly_prices(tickers: list[str], start: str, cache_path: Path, network: bool) -> pd.DataFrame:
    """Month-end closes (adjusted) for tickers; cached as parquet."""
    have = pd.read_parquet(cache_path) if cache_path.exists() else pd.DataFrame()
    todo = sorted(set(tickers) - set(have.columns), key=lambda t: (t not in ("SPY", "QQQ"), t))   # benchmarks first
    if network and todo:
        import yfinance as yf
        parts = []
        for i in range(0, len(todo), 200):
            chunk = todo[i:i + 200]
            try:
                df = yf.download(chunk, start=start, interval="1mo", auto_adjust=True, progress=False, threads=True)
                close = df["Close"] if isinstance(df.columns, pd.MultiIndex) else df[["Close"]].rename(columns={"Close": chunk[0]})
                parts.append(close)
            except Exception:  # noqa: BLE001
                continue
        if parts:
            new = pd.concat(parts, axis=1)
            new.index = pd.to_datetime(new.index).to_period("M").to_timestamp("M")
            new = new.groupby(level=0).last()
            have = pd.concat([have, new], axis=1) if len(have) else new
            missing = [t for t in todo if t not in have.columns]
            for t in missing:                               # remember misses so they are not refetched
                have[t] = np.nan
            have = have.loc[:, ~have.columns.duplicated()]
            have.to_parquet(cache_path)
    return have


def _month_end(d: str) -> pd.Timestamp:
    return pd.Timestamp(d).to_period("M").to_timestamp("M")


def book_return(book: pd.Series, px: pd.DataFrame, t0: pd.Timestamp, t1: pd.Timestamp) -> float | None:
    """Value-weighted return of a {ticker: weight} book from month-end t0 to t1."""
    if t0 not in px.index or t1 not in px.index:
        return None
    p0, p1 = px.loc[t0].reindex(book.index), px.loc[t1].reindex(book.index)
    ok = p0.notna() & p1.notna() & (p0 > 0)
    if book[ok].sum() < MIN_PRICED * book.sum():
        return None
    w = book[ok] / book[ok].sum()
    return float((w * (p1[ok] / p0[ok] - 1)).sum())


def replicate(rows: pd.DataFrame, filed_on: dict, px: pd.DataFrame, ticker_of: dict) -> pd.DataFrame:
    """Per (cik, period): holdings return and copy return of that quarter's book."""
    out = []
    r = rows.assign(t=rows["cusip"].map(lambda c: ticker_of.get(c, "")))
    r = r[r["t"] != ""]
    for cik, g in r.groupby("cik"):
        periods = sorted(g["period"].astype(str).unique())
        books = {q: d.groupby("t")["value_usd"].sum() for q, d in g.groupby(g["period"].astype(str))}
        for q, nq in zip(periods, periods[1:]):
            hr = book_return(books[q], px, _month_end(q), _month_end(nq))
            f0, f1 = filed_on.get((cik, q)), filed_on.get((cik, nq))
            cr = book_return(books[q], px, _month_end(f0), _month_end(f1)) if f0 and f1 else None
            out.append((cik, q, hr, cr))
    return pd.DataFrame(out, columns=["cik", "period", "ret", "copy_ret"])


def stats(rets: pd.DataFrame, bench: pd.Series, qqq: pd.Series) -> pd.DataFrame:
    """Annualised excess, information ratio, hit rate, max drawdown, beta, regime excess."""
    rows = []
    for cik, g in rets.groupby("cik"):
        g = g.dropna(subset=["ret"]).set_index("period")
        if len(g) < 8:
            continue
        b = bench.reindex(g.index)
        ex = (g["ret"] - b).dropna()
        cum = (1 + g["ret"]).cumprod()
        dd = float((cum / cum.cummax() - 1).min())
        pair = pd.DataFrame({"f": g["ret"], "m": qqq.reindex(g.index)}).dropna()   # quarters with both returns
        beta = (float(np.cov(pair["f"], pair["m"])[0, 1] / np.var(pair["m"], ddof=1))
                if len(pair) >= 8 and np.var(pair["m"]) > 0 else None)
        reg = []
        for _, a, z in REGIMES:
            m = (g.index >= a) & (g.index <= z) & b.notna().values
            reg.append(round(float(((1 + g["ret"][m]).prod() - (1 + b[m]).prod())), 4) if m.any() else None)
        cex = (g["copy_ret"] - bench.reindex(g.index)).dropna()
        rows.append({"cik": int(cik), "quarters": int(len(g)),
                     "ann_excess": round(float((1 + g["ret"]).prod() ** (4 / len(g)) - (1 + b).prod() ** (4 / len(g))), 4),
                     "ir": round(float(ex.mean() / ex.std() * 2), 2) if ex.std() > 0 else None,
                     "hit": round(float((ex > 0).mean()), 3), "max_dd": round(dd, 4),
                     "beta": round(beta, 2) if beta is not None else None,
                     "copy_ann_excess": round(float((1 + g["copy_ret"].dropna()).prod() ** (4 / max(1, len(cex))) - (1 + bench.reindex(cex.index)).prod() ** (4 / max(1, len(cex)))), 4) if len(cex) >= 8 else None,
                     "regimes": reg})
    return pd.DataFrame(rows)


def tag(st: pd.DataFrame, spy_dd: float) -> pd.DataFrame:
    st = st.copy()
    reg = pd.DataFrame(st["regimes"].tolist(), index=st.index)
    beats = (reg > 0).sum(axis=1)
    st["steady"] = (beats >= 4) & (st["max_dd"] >= spy_dd)
    rally, bear = reg[2], reg[3]
    st["regime_sensitive"] = (rally >= rally.quantile(0.8)) & (bear <= bear.quantile(0.2))
    return st


def run(rows: pd.DataFrame, filers: pd.DataFrame, cmap: dict, sector_of: dict, tracked: dict[int, str],
        price_cache: Path, network: bool, top: int = 200, picks_n: int = 25) -> dict:
    elig = eligible(rows, filers, cmap)
    giant = giants(rows, filers, cmap)
    r = rows[rows["cik"].isin(set(elig.index) | set(giant.index))].copy()
    r["period"] = r["period"].astype(str)
    def _priceable(info):          # equities and funds only; bonds / preferreds have no usable price series
        t = (info or {}).get("ticker", "")
        return t if t and " " not in t and (info or {}).get("type", "") not in ("Corp", "Muni", "Govt", "Preferred Stock", "Mtge") else ""
    ticker_of = {c: _priceable(cmap.get(c)) for c in r["cusip"].unique()}
    tickers = sorted({t for t in ticker_of.values() if t} | {"SPY", "QQQ"})
    px = monthly_prices(tickers, "2017-11-01", price_cache, network)
    eff = filers.sort_values("filed").drop_duplicates(["cik", "period"], keep="last")
    filed_on = {(int(c), str(p)): str(f) for c, p, f in zip(eff["cik"], eff["period"], eff["filed"])}
    rets = replicate(r, filed_on, px, ticker_of)
    periods = sorted(rets["period"].unique())
    nxt = dict(zip(periods, periods[1:]))
    spy = pd.Series({q: (px.at[_month_end(nxt[q]), "SPY"] / px.at[_month_end(q), "SPY"] - 1) for q in periods if q in nxt
                     and _month_end(q) in px.index and _month_end(nxt[q]) in px.index and "SPY" in px})
    qqq = pd.Series({q: (px.at[_month_end(nxt[q]), "QQQ"] / px.at[_month_end(q), "QQQ"] - 1) for q in periods if q in nxt
                     and _month_end(q) in px.index and _month_end(nxt[q]) in px.index and "QQQ" in px})
    st = stats(rets, spy, qqq)
    if st.empty:
        return {"rows": [], "picks": [], "regimes": [x[0] for x in REGIMES]}
    spy_cum = (1 + spy).cumprod()
    st = tag(st, float((spy_cum / spy_cum.cummax() - 1).min()))
    st_all = st.copy()
    st = st[st["cik"].isin(elig.index)].join(elig, on="cik")
    # tech share of the latest book
    last_q = r.groupby("cik")["period"].transform("max")
    lb = r[r["period"] == last_q]
    lb = lb.assign(sec=lb["cusip"].map(lambda c: sector_of.get(ticker_of.get(c, ""), "")), w=lb["value_usd"] / lb["book_value"])
    tech = lb[lb["sec"].isin(["Technology", "Communication Services", "Information Technology"])].groupby("cik")["w"].sum()
    st["tech_share"] = st["cik"].map(tech).fillna(0.0).round(3)
    st["years"] = st["first_filed"].map(lambda d: round((pd.Timestamp.now() - pd.Timestamp(d)).days / 365.25, 1) if isinstance(d, str) and d else None)
    st["tracked"] = st["cik"].map(lambda c: tracked.get(int(c), ""))
    st = st.sort_values("ir", ascending=False, na_position="last")
    stable = st[(st["years"].fillna(0) >= 3) & (st["ir"].fillna(-9) > 0)
                & (pd.DataFrame(st["regimes"].tolist(), index=st.index).iloc[:, [3, 4, 5]].gt(0).sum(axis=1) >= 2)
                & (st["tracked"] == "")]
    picks = stable.head(picks_n)
    def rec(x):
        return {"cik": int(x.cik), "name": clean(str(x.manager or "")), "book": round(float(x.book), 0), "top10": round(float(x.top10), 3),
                "tech": float(x.tech_share), "years": x.years, "q": int(x.quarters), "ex": x.ann_excess, "ir": x.ir,
                "hit": x.hit, "dd": x.max_dd, "beta": x.beta, "copy": x.copy_ann_excess, "reg": x.regimes,
                "steady": bool(x.steady), "sensitive": bool(x.regime_sensitive), "tracked": x.tracked}
    gs = giant.join(st_all.set_index("cik"), how="left")
    gs["tracked"] = [tracked.get(int(c), "") for c in gs.index]
    gs = gs.sort_values("book", ascending=False)
    giant_rows = [{"cik": int(c), "name": clean(str(x.manager or "")), "book": round(float(x.book), 0),
                   "top10": round(float(x.top10), 3), "top1": round(float(x.top1), 3), "period": x.period,
                   "years": round((pd.Timestamp.now() - pd.Timestamp(x.first_filed)).days / 365.25, 1) if isinstance(x.first_filed, str) else None,
                   "ex": None if pd.isna(x.ann_excess) else x.ann_excess, "ir": None if pd.isna(x.ir) else x.ir,
                   "dd": None if pd.isna(x.max_dd) else x.max_dd, "beta": None if pd.isna(x.beta) else x.beta,
                   "reg": x.regimes if isinstance(x.regimes, list) else [], "tracked": x.tracked}
                  for c, x in gs.iterrows()]
    return {"rows": [rec(x) for x in st.head(top).itertuples()], "picks": [rec(x) for x in picks.itertuples()],
            "giants": giant_rows,
            "regimes": [x[0] for x in REGIMES], "eligible": int(len(elig)), "scored": int(len(st)),
            "spy_dd": round(float((spy_cum / spy_cum.cummax() - 1).min()), 4)}
