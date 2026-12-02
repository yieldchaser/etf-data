"""Build docs/data/13f/*.json from data/13f/*.parquet.

    python -m thirteenf.build [--no-network]

Network (optional, cached under data/13f/): yfinance for split events, latest prices and
sectors; the live leaderboard for sectors already known to Conviction Labs.
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from . import names, securities, signals
from .resolve import load_config

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "13f"
OUT = ROOT / "docs" / "data" / "13f"
PUBLISH_QUARTERS = 12
CONSENSUS_ROWS = 250
NET_ROWS = 25           # net buyers / sellers per quarter, ranked over every security
SYSTEMATIC_FUND_ROWS = 300
LEADERBOARD_URL = "https://yieldchaser.github.io/etf-data/data/leaderboard.json"


def _write(name: str, obj) -> None:
    path = OUT / name
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(_finite(obj), separators=(",", ":"), default=_json_default, allow_nan=False), encoding="utf-8")
    tmp.replace(path)


def _finite(o):
    """Browsers reject NaN / Infinity in JSON: turn them into null everywhere."""
    if isinstance(o, float):
        return o if np.isfinite(o) else None
    if isinstance(o, dict):
        return {k: _finite(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_finite(v) for v in o]
    if isinstance(o, np.floating):
        return float(o) if np.isfinite(o) else None
    return o


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if np.isnan(o) else float(o)
    if isinstance(o, (pd.Timestamp,)):
        return o.strftime("%Y-%m-%d")
    raise TypeError(type(o))


def _r(x, nd=4):
    try:
        x = float(x)
    except (TypeError, ValueError):
        return None
    return None if np.isnan(x) else round(x, nd)


def _load_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def quarter_label(period: str) -> str:
    ts = pd.Timestamp(period)
    return f"{ts.year} Q{(ts.month - 1) // 3 + 1}"


def due_date(period: str) -> str:
    """13F is due 45 days after quarter end (next business day if a weekend)."""
    d = pd.Timestamp(period) + pd.Timedelta(days=45)
    while d.weekday() >= 5:
        d += pd.Timedelta(days=1)
    return d.strftime("%Y-%m-%d")


# ── market data (cached) ─────────────────────────────────────────────────────
def fetch_splits(tickers: list[str], cache_path: Path, network: bool) -> dict[str, list]:
    cache = _load_json(cache_path, {})
    todo = [t for t in tickers if t and t not in cache]
    if network and todo:
        import yfinance as yf
        for t in todo[:400]:
            try:
                s = yf.Ticker(t).splits
                cache[t] = [[d.strftime("%Y-%m-%d"), float(v)] for d, v in s.items()] if s is not None else []
            except Exception:  # noqa: BLE001
                cache[t] = []
        cache_path.write_text(json.dumps(cache, separators=(",", ":")), encoding="utf-8")
    return {t: [tuple(x) for x in cache.get(t, [])] for t in tickers}


def fetch_prices(tickers: list[str], cache_path: Path, network: bool, since: str | None = None,
                 splits_path: Path | None = None) -> dict[str, list]:
    """{ticker: [last_close, date]} (refreshed every build when online). With `since` and `splits_path`
    the same download also records stock splits after `since` ({ticker: [[date, ratio], ..]}), so
    prices reported at a quarter end can be put on today's share basis."""
    cache = _load_json(cache_path, {})
    recent = _load_json(splits_path, {}) if splits_path else {}
    if network and tickers:
        import yfinance as yf
        uniq = sorted({t for t in tickers if t and " " not in t})
        kw = {"start": since} if since else {"period": "7d"}
        for i in range(0, len(uniq), 150):
            chunk = uniq[i:i + 150]
            try:
                df = yf.download(chunk, interval="1d", auto_adjust=False, progress=False, actions=bool(since),
                                 group_by="ticker", threads=True, **kw)
            except Exception:  # noqa: BLE001
                continue
            for t in chunk:
                try:
                    d = df[t] if len(chunk) > 1 else df
                    s = d["Close"].dropna()
                    if len(s):
                        cache[t] = [round(float(s.iloc[-1]), 4), s.index[-1].strftime("%Y-%m-%d")]
                        if since and "Stock Splits" in d:
                            sp = d["Stock Splits"].fillna(0)
                            recent[t] = [[ix.strftime("%Y-%m-%d"), float(v)] for ix, v in sp[sp > 0].items()]
                except Exception:  # noqa: BLE001
                    pass
        cache_path.write_text(json.dumps(cache, separators=(",", ":")), encoding="utf-8")
        if splits_path:
            splits_path.write_text(json.dumps({t: v for t, v in recent.items() if v}, separators=(",", ":")), encoding="utf-8")
    return cache


def split_after(events: list, period: str) -> float:
    """How many of today's shares one share at `period` became (product of split ratios after it)."""
    f = 1.0
    for d, ratio in events or []:
        if d > period and ratio and ratio > 0:
            f *= float(ratio)
    return f


def _merge_splits(base: dict[str, list], extra: dict[str, list]) -> dict[str, list]:
    out = dict(base)
    for t, ev in extra.items():
        seen = {tuple(x) for x in out.get(t, [])}
        out[t] = sorted(seen | {tuple(x) for x in ev})
    return out


def fetch_sectors(tickers: list[str], cache_path: Path, network: bool, budget_s: float = 240) -> dict[str, str]:
    """Yahoo sector per ticker, cached. Tickers come most important first; earlier misses (rate limits)
    are retried within the time budget, so coverage fills in over a few builds."""
    cache = _load_json(cache_path, {})
    if network:
        if not cache.get("__lb_seeded__"):
            try:
                import requests
                lb = requests.get(LEADERBOARD_URL, timeout=60).json()
                for r in lb:
                    if r.get("sector") and r["sector"] != "Unknown":
                        cache.setdefault(r["ticker"], r["sector"])
                cache["__lb_seeded__"] = "1"
            except Exception:  # noqa: BLE001
                pass
        import yfinance as yf
        t_end = time.time() + budget_s
        for t in [t for t in tickers if t and not cache.get(t)]:
            if time.time() > t_end:
                break
            try:
                cache[t] = yf.Ticker(t).info.get("sector") or ""
            except Exception:  # noqa: BLE001
                cache[t] = ""
        cache_path.write_text(json.dumps(cache, separators=(",", ":")), encoding="utf-8")
    return {t: cache.get(t, "") for t in tickers}


def classify_sectors(tickers: list[str], network: bool, every: bool = False) -> dict[str, str]:
    """GICS sector per ticker: factor ETF holdings first (exact, no network), then the leaderboard and
    Yahoo for the rest. `every` returns every ticker known to any source."""
    from . import factors as factor_mod
    seed = factor_mod.sector_seed()
    missing = [t for t in tickers if factor_mod._norm(t) not in seed]
    fetched = fetch_sectors(missing, DATA / "sectors.json", network) if missing or every else {}
    if every:
        fetched = {k: v for k, v in _load_json(DATA / "sectors.json", {}).items() if not k.startswith("__")}
        out = {t: factor_mod.norm_sector(v) for t, v in fetched.items()}
        out.update({t: v for t, v in seed.items()})
        return {t: v for t, v in out.items() if v}
    return {t: seed.get(factor_mod._norm(t)) or factor_mod.norm_sector(fetched.get(t)) for t in tickers}


# ── build ─────────────────────────────────────────────────────────────────────
def build(network: bool = True) -> dict:
    t0 = time.time()
    cfg = load_config()
    groups = cfg["groups"]
    res = [r for r in _load_json(DATA / "resolution.json", []) if r.get("cik") and r["status"] in ("pinned", "resolved", "resolved-ambiguous")]
    by_id = {f["id"]: f for f in cfg["funds"]}
    funds = []
    for r in res:
        f = by_id.get(r["id"], {})
        funds.append({"id": r["id"], "name": f.get("name", r["name"]), "group": r["group"], "cik": int(r["cik"]),
                      "people": f.get("people", ""), "status": f.get("status", "active"), "sec_name": r.get("sec_name", "")})
    cik_fund = {f["cik"]: f for f in funds}

    pos = pd.read_parquet(DATA / "positions.parquet")
    books = pd.read_parquet(DATA / "books.parquet")
    pos = pos[pos["cik"].isin(cik_fund)]
    from .normalize import fix_units
    pos, books, unit_fixed = fix_units(pos, books)
    if unit_fixed:
        print(f"  unit fix: {len(unit_fixed)} books reported in thousands after 2023, scaled x1000")
    cmap = securities.load(DATA / "cusip_map.json")
    keys = securities.security_keys(pos["cusip"].unique().tolist(), cmap)

    kp = signals.keyed_positions(pos, keys)
    kp = signals.add_weights(kp, books)
    # representative ticker / name per key: the class with the largest value
    cls = pos.assign(key=pos["cusip"].map(lambda c: keys.get(c, c)),
                     v=pos[["long_value", "call_value", "put_value"]].sum(axis=1))
    rep = cls.sort_values("v", ascending=False).drop_duplicates("key")
    key_info = {}
    for r in rep.itertuples():
        info = cmap.get(r.cusip) or {}
        key_info[r.key] = {"t": (info.get("ticker") or "").rstrip("*"), "n": names.clean(info.get("name") or r.issuer or "")[:60],
                           "f": 1 if securities.is_fund(info) else 0}
    ticker_of = {k: v["t"] for k, v in key_info.items()}

    # split events only where a share ratio looks like a split
    raw_acts = signals.fund_actions(kp)
    sus = raw_acts[(raw_acts["share_chg"].notna()) & ((raw_acts["share_chg"] >= 0.9) | (raw_acts["share_chg"] <= -0.45))]
    split_tickers = sorted({ticker_of.get(k, "") for k in sus["key"]} - {""})
    splits = fetch_splits(split_tickers, DATA / "splits.json", network)
    # splits seen by the last build's price download cover tickers whose cached history is stale
    splits = _merge_splits(splits, {t: v for t, v in _load_json(DATA / "splits_recent.json", {}).items() if t in splits})
    acts = signals.fund_actions(kp, splits, ticker_of) if splits else raw_acts

    all_periods = sorted(kp["period"].unique())
    periods = all_periods[-PUBLISH_QUARTERS:]
    active = [f for f in funds if f["status"] != "history"]

    # filing status per published quarter (vs funds that filed the quarter before)
    filed_by_period = kp.groupby("period")["cik"].apply(lambda s: set(s.unique())).to_dict()
    filing = {}
    for i, q in enumerate(all_periods):
        prev = filed_by_period.get(all_periods[i - 1], set()) if i else set()
        expected = {f["cik"] for f in active} & (prev | filed_by_period.get(q, set()))
        filing[q] = {"filed": len(filed_by_period.get(q, set()) & expected), "expected": len(expected), "due": due_date(q)}
    default_period = next((q for q in reversed(periods)
                           if filing[q]["expected"] and filing[q]["filed"] / filing[q]["expected"] >= 0.6), periods[-1])

    metrics = signals.fund_metrics(kp, books, acts)
    copy = signals.copyability(kp, acts)

    # selections: all fundamental groups together, each group, and the systematic lens
    consensus_groups = [g for g, v in groups.items() if v.get("consensus")]
    systematic_groups = [g for g, v in groups.items() if v.get("systematic")]
    selections = {"all": consensus_groups, **{g: [g] for g in consensus_groups}}
    # Large concentrated portfolios: chosen by the numbers, whatever group a fund is in (TCI-style books)
    lastm = metrics.sort_values("period").groupby("cik").tail(1).set_index("cik")
    giant_ciks = {int(c) for c, r in lastm.iterrows()
                  if r["value"] >= 5e9 and r["top10"] >= 0.70 and r["period"] >= periods[max(0, len(periods) - 3)]
                  and cik_fund.get(int(c), {}).get("group") not in systematic_groups}
    giant_ciks |= {f["cik"] for f in funds if f["group"] == "concentrated"}
    if giant_ciks:
        selections["giants"] = ["__giants__"]
    if any(f["group"] == "scout" for f in funds):
        selections["scout"] = ["scout"]
    selections["systematic"] = systematic_groups

    prices_needed = set()
    cons_out, changes_out, ranks, heat_out, totals_out, net_out = {}, {}, {}, {}, {}, {}
    for sel, gs in selections.items():
        ciks = giant_ciks if sel == "giants" else {f["cik"] for f in funds if f["group"] in gs}
        cons_out[sel], changes_out[sel], net_out[sel] = {}, {}, {}
        rank_hist, frames = {}, {}
        totals_out[sel] = {}
        for q in periods:
            c = signals.consensus(kp, acts, ciks, q)
            if c.empty:
                continue
            frames[q] = c.set_index("key")
            filed_q = {x for x in filed_by_period.get(q, set()) if x in ciks}
            totals_out[sel][q] = {"funds": len(filed_q), "new": int(c["new"].sum()), "added": int(c["added"].sum()),
                                  "trimmed": int(c["trimmed"].sum()), "exited": int(c["exited"].sum()),
                                  "securities": int((c["holders"] > 0).sum()),
                                  "funds_cik": sorted(int(x) for x in filed_q)}
            c = c[(c["holders"] > 0) | (c["exited"] > 0)]
            rank_hist[q] = c.reset_index(drop=True).reset_index().set_index("key")["index"] + 1
            top = c.head(CONSENSUS_ROWS)
            cons_out[sel][q] = [cons_row(r) for r in top.itertuples()]
            # net buying / selling ranks the whole quarter, not just the top rows by score
            net = c.assign(net=c["new"] + c["added"] - c["trimmed"] - c["exited"])
            buy = net[net["net"] > 0].sort_values(["net", "holders"], ascending=False).head(NET_ROWS)
            sell = net[net["net"] < 0].sort_values(["net", "holders_prev"], ascending=[True, False]).head(NET_ROWS)
            net_out[sel][q] = {"buy": [cons_row(r) for r in buy.itertuples()], "sell": [cons_row(r) for r in sell.itertuples()]}
            prices_needed |= {ticker_of.get(k, "") for k in set(top["key"]) | set(buy["key"]) | set(sell["key"])}
            a = acts[(acts["period"] == q) & acts["cik"].isin(ciks)]
            def _lst(df, col, asc=False, n=40):
                d = df.sort_values(col, ascending=asc).head(n)
                return [[int(x.cik), x.key, _r(x.weight), _r(x.prev_weight), _r(x.share_chg)] for x in d.itertuples()]
            changes_out[sel][q] = {
                "new": _lst(a[a["action"] == "NEW"], "weight"),
                "exit": _lst(a[a["action"] == "EXIT"], "prev_weight"),
                "add": _lst(a[a["action"] == "ADD"].assign(dw=lambda d: d["weight"] - d["prev_weight"]), "dw"),
                "trim": _lst(a[a["action"] == "TRIM"].assign(dw=lambda d: d["weight"] - d["prev_weight"]), "dw", asc=True),
            }
        # heatmap: the default quarter's top 40 by score, across the last 8 quarters
        hq = [q for q in periods[-8:] if q in frames]
        base = frames.get(default_period, frames[hq[-1]] if hq else pd.DataFrame())
        hk = [k for k in base[base["holders"] > 0].index[:40]] if len(base) else []
        heat_out[sel] = {"periods": hq, "keys": hk,
                         "holders": [[int(frames[q].at[k, "holders"]) if k in frames[q].index else 0 for q in hq] for k in hk],
                         "weight": [[_r(frames[q].at[k, "avg_weight"]) if k in frames[q].index else 0 for q in hq] for k in hk]}
        rh = pd.DataFrame(rank_hist)
        rising, falling = signals.steady(rh, [q for q in periods[-6:] if q in rh.columns])
        ranks[sel] = {"rising": [[k, [None if pd.isna(rh.at[k, q]) else int(rh.at[k, q]) for q in periods[-6:] if q in rh.columns]] for k in rising[:40]],
                      "falling": [[k, [None if pd.isna(rh.at[k, q]) else int(rh.at[k, q]) for q in periods[-6:] if q in rh.columns]] for k in falling[:40]]}
        prices_needed |= {ticker_of.get(k, "") for k, _ in ranks[sel]["rising"] + ranks[sel]["falling"]}

    # fund files
    fund_rows = []
    for f in funds:
        g = kp[kp["cik"] == f["cik"]]
        m = metrics[metrics["cik"] == f["cik"]].sort_values("period")
        if m.empty:
            continue
        a = acts[acts["cik"] == f["cik"]]
        act_map = {(x.period, x.key): (x.action, x.share_chg) for x in a.itertuples()}
        is_sys = f["group"] in systematic_groups
        fper = sorted(g["period"].unique())
        if is_sys:
            fper = fper[-8:]
        qs = []
        for q in fper:
            d = g[g["period"] == q].copy()
            d["size"] = d[["long_value", "call_value", "put_value"]].sum(axis=1)
            d = d.sort_values(["long_value", "size"], ascending=False)
            if is_sys:
                d = d.head(SYSTEMATIC_FUND_ROWS)
            exits = a[(a["period"] == q) & (a["action"] == "EXIT")]
            hold = [[x.key, _r(x.long_value, 0), _r(x.long_shares, 0), _r(x.weight), None if pd.isna(x.rank) else int(x.rank),
                     *(act_map.get((q, x.key), ("", None))[0:1]), _r(act_map.get((q, x.key), ("", None))[1]),
                     _r(x.call_value, 0), _r(x.put_value, 0)] for x in d.itertuples()]
            hold += [[x.key, 0, 0, 0, None, "EXIT", None, 0, 0] for x in exits.itertuples()]
            mm = m[m["period"] == q].iloc[0]
            qs.append({"p": q, "filed": mm["filed"], "value": _r(mm["value"], 0), "value_all": _r(mm["value_all"], 0),
                       "n": int(mm["positions"]), "h": hold})
            for x in hold[:25]:
                prices_needed.add(ticker_of.get(x[0], ""))
        _write(f"funds/{f['id']}.json", {"id": f["id"], "quarters": qs})
        last = m.iloc[-1]
        # material changes: reported book far below its recent high, filings stopped, mostly options
        flags = []
        prior = m["value"].iloc[-5:-1]
        if len(prior) and prior.max() > 0 and last["value"] < 0.35 * prior.max():
            flags.append(f"Reported long book {1 - last['value'] / prior.max():.0%} below its 4-quarter high")
        if last["period"] < periods[max(0, len(periods) - 3)]:
            flags.append(f"Last 13F filed for {quarter_label(last['period'])}")
        if last["options_share"] >= 0.5 and f["group"] not in systematic_groups:   # options are inventory for systematic books
            flags.append(f"Options are {last['options_share']:.0%} of reported value")
        top_now = [ticker_of.get(h[0]) or key_info.get(h[0], {}).get("n", h[0]).split(" ")[0] for h in (qs[-1]["h"] if qs else []) if h[5] != "EXIT"][:5]
        fund_rows.append({**f, "flags": flags, "giant": f["cik"] in giant_ciks, "top": top_now, "latest": {"p": last["period"], "filed": last["filed"], "value": _r(last["value"], 0),
                                          "value_all": _r(last["value_all"], 0), "positions": int(last["positions"]),
                                          "top10": _r(last["top10"]), "eff_n": _r(last["eff_n"], 1),
                                          "turnover": _r(last["turnover"]), "options_share": _r(last["options_share"]),
                                          "opened": int(last["opened"]), "closed": int(last["closed"])},
                          "turnover_avg": _r(m["turnover"].tail(8).mean()),
                          "copy": _r(copy.get(f["cik"])),
                          "first": m.iloc[0]["period"], "quarters": int(len(m)),
                          "hist": [[r.period, _r(r.value, 0), _r(r.value_all, 0), int(r.positions)] for r in m.itertuples()]})

    # overlap among fundamental funds that filed the default quarter
    ov_funds = [f for f in fund_rows if f["group"] in consensus_groups and f["latest"]["p"] >= default_period]
    ov = signals.overlap(kp, default_period, [f["cik"] for f in ov_funds])
    ov_ids = {f["cik"]: f["id"] for f in ov_funds}
    overlap_out = {"p": default_period, "ids": [ov_ids[c] for c in ov.columns],
                   "m": [[_r(v, 3) for v in row] for row in ov.values]}

    # options: hedges vs directional bets, per selection (fundamental funds only)
    from . import options as opt_mod
    is_fund_key = {k: bool(v.get("f")) for k, v in key_info.items()}
    opts = opt_mod.classify(kp, is_fund_key)
    book_by = books.set_index(["cik", "period"])["long_value"]
    options_out = {}
    for sel in [x for x in selections if x != "systematic"]:
        ciks = giant_ciks if sel == "giants" else {f["cik"] for f in funds if f["group"] in selections[sel]}
        views = {}
        for q in periods:
            v = opt_mod.stock_views(opts, ciks, q, is_fund=is_fund_key)
            v["hedgers"] = [[c, n, _r(n / book_by.get((c, q), float("nan")), 4)] for c, n in v["hedgers"]]
            views[q] = v
            used_opt = {x[0] for lst in (v["bearish"], v["bullish"], v["protective"]) for x in lst}
            prices_needed.update(ticker_of.get(k, "") for k in used_opt)
        options_out[sel] = {"series": opt_mod.market_series(opts, books, ciks, all_periods), "views": views}
    # securities referenced anywhere
    used = set()
    for sel in cons_out.values():
        for rows in sel.values():
            used |= {r[0] for r in rows}
    for sel in options_out.values():
        for v in sel["views"].values():
            used |= {x[0] for lst in (v["bearish"], v["bullish"], v["protective"]) for x in lst}
    for sel in heat_out.values():
        used |= set(sel["keys"])
    for sel in net_out.values():
        for v in sel.values():
            used |= {r[0] for lst in v.values() for r in lst}
    for sel in changes_out.values():
        for q in sel.values():
            for lst in q.values():
                used |= {r[1] for r in lst}
    for f in fund_rows:
        for q in _load_json(OUT / f"funds/{f['id']}.json", {}).get("quarters", []):
            used |= {h[0] for h in q["h"]}
    tick = sorted({ticker_of.get(k, "") for k in used} - {""})
    prices = fetch_prices(sorted(prices_needed - {""}), DATA / "prices_now.json", network,
                          since=periods[0], splits_path=DATA / "splits_recent.json")
    # quarter-end prices on today's share basis, so "since quarter end" is not distorted by a later split
    recent_splits = _load_json(DATA / "splits_recent.json", {})
    for sel in cons_out:
        for q, rows_q in list(cons_out[sel].items()) + [(q, r) for q, v in net_out[sel].items() for r in v.values()]:
            for row in rows_q:
                f = split_after(recent_splits.get(ticker_of.get(row[0], ""), []), q)
                if f != 1.0 and row[17]:
                    row[17] = _r(row[17] / f)
    # sectors for every ticker held in published quarters (feeds fund sector bars and group sector mix)
    held = kp[kp["period"].isin(periods) & (kp["long_value"] > 0)]
    held = held.assign(t=held["key"].map(lambda k: "" if key_info.get(k, {}).get("f") else ticker_of.get(k, "")))
    held_ticks = [t for t in held.groupby("t")["weight"].sum().sort_values(ascending=False).index if t]   # biggest first
    from . import factors as factor_mod
    sectors = classify_sectors(list(dict.fromkeys(held_ticks + tick)), network)
    fund_ticks = {ticker_of.get(k, "") for k, v in key_info.items() if v.get("f")} - {""}
    sectors.update({t: "ETFs & funds" for t in fund_ticks})
    fsel = {s: {f["cik"] for f in funds if f["group"] in gs} for s, gs in selections.items()}
    _write("factors.json", factor_mod.build(kp, fsel, all_periods[-24:], ticker_of, sectors))
    if (DATA / "scout_rows.parquet").exists() and (DATA / "filers.parquet").exists():
        from . import scout as scout_mod
        sc = scout_mod.run(pd.read_parquet(DATA / "scout_rows.parquet"), pd.read_parquet(DATA / "filers.parquet"), cmap,
                           classify_sectors([], False, every=True), {f["cik"]: f["id"] for f in funds},
                           DATA / "prices_monthly.parquet", network)
        _write("scout.json", sc)
        picks = [{"cik": x["cik"], "name": x["name"], "group": "scout"} for x in sc["picks"]]
        picks += [{"cik": x["cik"], "name": x["name"], "group": "concentrated"} for x in sc.get("giants", [])
                  if not x["tracked"] and x["cik"] not in {p["cik"] for p in picks}]
        (DATA / "scout_picks.json").write_text(json.dumps(picks, indent=1), encoding="utf-8")
    conviction = conviction_tickers()
    sec_out = {k: [key_info.get(k, {}).get("t", ""), key_info.get(k, {}).get("n", k), sectors.get(ticker_of.get(k, ""), "") or "",
                   key_info.get(k, {}).get("f", 0), 1 if key_info.get(k, {}).get("t", "") in conviction else 0] for k in used}

    # per-stock holders across tracked funds (stock view), last 8 quarters
    stock_keys = set()
    for rows in cons_out["all"].values():
        stock_keys |= {r[0] for r in rows[:150]}
    for v in net_out["all"].values():
        stock_keys |= {r[0] for lst in v.values() for r in lst}
    sp = kp[kp["key"].isin(stock_keys) & kp["period"].isin(periods[-8:])]
    stocks = {}
    for (k, q), d in sp.groupby(["key", "period"]):
        stocks.setdefault(k, {})[q] = [[int(x.cik), _r(x.weight), act_map_all(acts, x.cik, q, k), _r(x.call_value, 0), _r(x.put_value, 0)]
                                       for x in d.itertuples() if x.long_value > 0 or x.call_value > 0 or x.put_value > 0]

    meta = {"built": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "periods": periods,
            "labels": {q: quarter_label(q) for q in periods}, "default": default_period,
            "filing": {q: filing[q] for q in periods},
            "groups": {g: {"label": v["label"], "consensus": bool(v.get("consensus")), "systematic": bool(v.get("systematic"))} for g, v in groups.items()},
            "selections": {s: gs for s, gs in selections.items()},
            "weights": {"breadth": W(signals.W_BREADTH), "size": W(signals.W_SIZE), "buying": W(signals.W_BUYING)},
            "counts": {"funds": len(fund_rows), "configured": len(cfg["funds"])}}
    _write("meta.json", meta)
    _write("funds.json", fund_rows)
    _write("securities.json", sec_out)
    _write("prices.json", {t: prices[t] for t in tick if t in prices})
    for sel in selections:
        _write(f"consensus_{sel}.json", {"rows": cons_out[sel], "changes": changes_out[sel], "steady": ranks[sel],
                                         "heat": heat_out[sel], "totals": totals_out[sel],
                                         "net": net_out[sel]})
    _write("overlap.json", overlap_out)
    # filings feed: latest 13Fs of tracked funds and their 13D / 13G stakes
    feed_13f = []
    fpath = DATA / "filers.parquet"
    if fpath.exists():
        fl = pd.read_parquet(fpath, columns=["accession", "cik", "period", "filed", "form", "amend_type"])
        fl = fl[fl["cik"].isin(cik_fund)].sort_values("filed", ascending=False).head(120)
        feed_13f = [[cik_fund[int(r.cik)]["id"], r.period, r.filed, r.form, r.amend_type, r.accession] for r in fl.itertuples()]
    stake_rows = sorted(_load_json(DATA / "stakes.json", {}).values(), key=lambda x: x.get("filed", ""), reverse=True)[:300]
    _write("feed.json", {"filings": feed_13f, "stakes": stake_rows,
                         "launches": _load_json(DATA / "formd.json", {}).get("rows", [])[:200]})
    _write("stocks.json", stocks)
    _write("options.json", options_out)
    print(f"13F build: {len(fund_rows)} funds, {len(periods)} quarters, {len(used)} securities, "
          f"default {default_period}, {time.time() - t0:.0f}s")
    return meta


def conviction_tickers() -> set[str]:
    """Tickers that have a page on the ETF conviction dashboard (stock.html reads data/history/<ticker>.json).
    Used so the 13F page only links to stock pages that exist."""
    hist = ROOT / "docs" / "data" / "history"
    return {f.stem for f in hist.glob("*.json")} if hist.exists() else set()


def cons_row(r) -> list:
    """One consensus row (index layout documented in docs/13f.js)."""
    return [r.key, int(r.holders), int(r.holders_prev), int(r.new), int(r.added), int(r.trimmed),
            int(r.exited), _r(r.avg_weight), _r(r.avg_weight_chg), _r(r.max_weight),
            int(r.max_cik) if not pd.isna(r.max_cik) else None, int(r.top10),
            _r(r.call_value, 0), _r(r.put_value, 0), int(r.call_funds), int(r.put_funds),
            _r(r.value, 0), _r(r.reported_price), _r(r.score, 1),
            _r(r.s_breadth, 3), _r(r.s_size, 3), _r(r.s_buying, 3)]


def W(x):
    return round(float(x), 2)


_ACT_CACHE: dict = {}


def act_map_all(acts: pd.DataFrame, cik, period, key) -> str:
    if not _ACT_CACHE.get("_built"):
        _ACT_CACHE.update({(r.cik, r.period, r.key): r.action for r in acts.itertuples()})
        _ACT_CACHE["_built"] = True
    return _ACT_CACHE.get((cik, period, key), "")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-network", action="store_true")
    build(network=not ap.parse_args().no_network)


if __name__ == "__main__":
    main()
