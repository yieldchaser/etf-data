"""Backtest of the v4 conviction signals with overlapping-cohort, daily-NAV accounting.

    python -m conviction.cohort_backtest --flags docs/data/flag_history.json \
        --details docs/data/details --output docs/data/backtest.json

Why this design
---------------
Signals fire every week, but each position is held for H days, so positions overlap. Compounding
each 30-day trade one after another (the old backtest) counts the same capital four or five times
over and produced impossible curves (+1,239% in five weeks). Here capital is split into
ceil(H / 7) sleeves. Every week one sleeve buys that week's basket (equal weight) and holds it
for H calendar days; a sleeve with nothing to hold sits in cash. The portfolio's daily return is
the average of its sleeves' daily returns, and NAV compounds those daily returns. This is the
standard overlapping-portfolio method (Jegadeesh & Titman, 1993).

Strategies (v4 signals from flag_history.json)
- hc_entry      names that entered HIGH CONVICTION during the week
- burst         fund-backed BURST fired during the week
- crater        fund-backed CRATER fired during the week (a warning: expected to lag)
- top10         the 10 best-ranked names on the cohort date
Benchmark: SPY over the same dates. Prices: docs/data/details/<TICKER>.json (daily closes,
local currency). Names without a price on the entry date are skipped and counted.
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from bisect import bisect_left, bisect_right
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

HOLDS = (7, 14, 30, 60)
STRATEGIES = {
    "hc_entry": ("HC entry", "Names that entered HIGH CONVICTION during the week"),
    "burst": ("BURST (fund-backed)", "Fund-confirmed BURST fired during the week"),
    "crater": ("CRATER (fund-backed)", "Fund-confirmed CRATER fired during the week - a warning, expected to lag"),
    "top10": ("Top-10 by rank", "The ten best-ranked names on each weekly cohort date"),
}
MAX_TRADES = 600     # most recent trades kept per strategy and hold period in the output


def _d(s: str) -> date:
    return date.fromisoformat(s[:10])


class PriceBook:
    """Daily closes per ticker with 'on or after' and 'on or before' lookups."""

    def __init__(self, series: dict[str, list[tuple[str, float]]]):
        self.dates: dict[str, list[str]] = {}
        self.px: dict[str, list[float]] = {}
        for t, rows in series.items():
            rows = sorted((d, float(p)) for d, p in rows if p is not None and float(p) > 0)
            if rows:
                self.dates[t] = [r[0] for r in rows]
                self.px[t] = [r[1] for r in rows]

    def has(self, t: str) -> bool:
        return t in self.dates

    def window(self, t: str, start: str, end: str) -> tuple[list[str], list[float]]:
        """Closes from the first trading day on or after `start` through the last on or before `end`."""
        ds = self.dates.get(t)
        if not ds:
            return [], []
        i, j = bisect_left(ds, start), bisect_right(ds, end)
        return ds[i:j], self.px[t][i:j]


def load_details(details_dir: Path, tickers: set[str]) -> dict[str, list]:
    out = {}
    for t in tickers:
        stem = "".join(c if (c.isalnum() or c in "._-") else "_" for c in t).rstrip(". ")
        f = details_dir / f"{stem}.json"
        if f.exists():
            try:
                out[t] = json.loads(f.read_text(encoding="utf-8")).get("prices") or []
            except (OSError, ValueError):
                pass
    return out


def load_benchmark(start: str, cache: Path | None = None) -> list[tuple[str, float]]:
    """SPY daily closes (yfinance); the cached copy is used when the download fails."""
    rows: list[tuple[str, float]] = []
    try:
        import yfinance as yf
        df = yf.download("SPY", start=start, interval="1d", auto_adjust=True, progress=False)
        close = df["Close"]
        if hasattr(close, "columns"):
            close = close.iloc[:, 0]
        rows = [(ix.strftime("%Y-%m-%d"), float(v)) for ix, v in close.dropna().items()]
    except Exception as exc:  # noqa: BLE001
        print(f"SPY download failed: {exc}", file=sys.stderr)
    if cache is not None:
        if len(rows) > 20:
            cache.parent.mkdir(parents=True, exist_ok=True)
            cache.write_text(json.dumps(rows), encoding="utf-8")
        elif cache.exists():
            rows = [tuple(r) for r in json.loads(cache.read_text(encoding="utf-8"))]
    return rows


def weekly_cohorts(flags: dict[str, list[dict]]) -> tuple[list[str], dict[str, dict[str, list[str]]]]:
    """Cohort dates (first snapshot of each ISO week) and, per strategy, the basket formed on each."""
    snaps = sorted({e["d"] for rows in flags.values() for e in rows})
    week_first: dict[tuple, str] = {}
    for s in snaps:
        k = _d(s).isocalendar()[:2]
        week_first.setdefault(k, s)
    cohort_dates = sorted(week_first.values())
    nxt = {c: (cohort_dates[i + 1] if i + 1 < len(cohort_dates) else "9999-12-31") for i, c in enumerate(cohort_dates)}
    baskets = {k: {c: [] for c in cohort_dates} for k in STRATEGIES}

    def cohort_of(d: str) -> str | None:
        # events between one cohort date and the next are bought at the next cohort date
        i = bisect_right(cohort_dates, d)
        return cohort_dates[i] if i < len(cohort_dates) else None

    for t, rows in flags.items():
        rows = sorted(rows, key=lambda e: e["d"])
        prev = None
        for e in rows:
            if prev is not None:
                c = cohort_of(e["d"]) if e["d"] not in nxt else e["d"]
                if c:
                    if e.get("flag") == "HIGH_CONVICTION" and prev.get("flag") != "HIGH_CONVICTION":
                        baskets["hc_entry"][c].append(t)
                    if e.get("burst") and not prev.get("burst"):
                        baskets["burst"][c].append(t)
                    if e.get("crater") and not prev.get("crater"):
                        baskets["crater"][c].append(t)
            if e["d"] in nxt and e.get("rank") and e["rank"] <= 10:
                baskets["top10"][e["d"]].append(t)
            prev = e
    for k in baskets:
        for c in baskets[k]:
            baskets[k][c] = sorted(set(baskets[k][c]))
    return cohort_dates, baskets


GLITCH = 0.40      # a one-day move this large that reverses the next day is a bad print, not a trade


def clean_returns(ds: list[str], px: list[float]) -> dict[str, float]:
    """Daily returns with one-day spikes removed: a jump of 40%+ that the next day reverses
    (price back within 15% of where it started) is a data error, so both days count as flat.
    A real move that sticks is kept."""
    out = {}
    skip = set()
    for i in range(1, len(ds)):
        r = px[i] / px[i - 1] - 1
        if abs(r) >= GLITCH and i + 1 < len(ds) and abs(px[i + 1] / px[i - 1] - 1) < 0.15:
            skip.update({i, i + 1})
    for i in range(1, len(ds)):
        ratio = px[i] / px[i - 1]
        # a 4x jump or 75% fall in one day is a unit/feed error (e.g. 0.56 -> 56.00), not a trade
        out[ds[i]] = 0.0 if (i in skip or ratio > 4 or ratio < 0.25) else ratio - 1
    return out


def _cohort_daily(book: PriceBook, names: list[str], entry: str, exit_: str):
    """Equal-weight daily returns of a basket held from entry to exit, plus per-name trades."""
    per_name = {}
    trades, skipped = [], 0
    for t in names:
        ds, px = book.window(t, entry, exit_)
        if len(ds) < 2:
            skipped += 1
            continue
        rets = clean_returns(ds, px)
        per_name[t] = rets
        growth = 1.0
        for r in rets.values():
            growth *= 1 + r
        trades.append({"t": t, "in": ds[0], "out": ds[-1], "ret": round(growth - 1, 5)})
    days = sorted({d for m in per_name.values() for d in m})
    daily = {}
    for d in days:
        rs = [m[d] for m in per_name.values() if d in m]
        daily[d] = sum(rs) / len(rs)
    return daily, trades, skipped


def _stats(nav: list[tuple[str, float]], trades: list[dict]) -> dict:
    if len(nav) < 2:
        return {}
    vals = [v for _, v in nav]
    rets = [vals[i] / vals[i - 1] - 1 for i in range(1, len(vals))]
    mean = sum(rets) / len(rets)
    sd = math.sqrt(sum((r - mean) ** 2 for r in rets) / max(1, len(rets) - 1))
    peak, mdd = vals[0], 0.0
    for v in vals:
        peak = max(peak, v)
        mdd = min(mdd, v / peak - 1)
    days = (_d(nav[-1][0]) - _d(nav[0][0])).days or 1
    total = vals[-1] / vals[0] - 1
    ex = [t["excess"] for t in trades if t.get("excess") is not None]
    return {
        "total_return": round(total, 5),
        "ann_return": round((1 + total) ** (365 / days) - 1, 5) if days >= 60 else None,
        "ann_vol": round(sd * math.sqrt(252), 5),
        "sharpe": round(mean / sd * math.sqrt(252), 3) if sd > 0 else None,
        "max_drawdown": round(mdd, 5),
        "n_trades": len(trades),
        "win_rate": round(sum(1 for t in trades if t["ret"] > 0) / len(trades), 4) if trades else None,
        "avg_trade": round(sum(t["ret"] for t in trades) / len(trades), 5) if trades else None,
        "beat_spy_rate": round(sum(1 for x in ex if x > 0) / len(ex), 4) if ex else None,
        "avg_excess": round(sum(ex) / len(ex), 5) if ex else None,
        "days": days,
    }


def universe_index(book: PriceBook, tickers: list[str], calendar: list[str]) -> list[tuple[str, float]]:
    """Equal-weight index of every tracked name with a price, rebalanced daily (no network needed)."""
    rets = {d: [] for d in calendar}
    cal = set(calendar)
    for t in tickers:
        ds, px = book.dates.get(t), book.px.get(t)
        if not ds:
            continue
        i0 = bisect_left(ds, calendar[0]) if calendar else 0
        for i in range(max(1, i0), len(ds)):
            if ds[i] in cal:
                r = px[i] / px[i - 1] - 1
                if abs(r) < 0.5:                       # drop data glitches
                    rets[ds[i]].append(r)
    out, v = [], 1.0
    for d in calendar:
        if rets[d]:
            v *= 1 + sum(rets[d]) / len(rets[d])
        out.append((d, round(v, 6)))
    return out


def run(flags: dict, book: PriceBook, bench: list[tuple[str, float]], holds=HOLDS) -> dict:
    cohort_dates, baskets = weekly_cohorts(flags)
    if not bench:      # no SPY: use the US trading calendar of a liquid name, and only the universe benchmark
        for proxy in ("AAPL", "MSFT", "NVDA"):
            if book.has(proxy):
                bench = []
                cal_src = list(zip(book.dates[proxy], book.px[proxy]))
                break
        else:
            cal_src = []
    else:
        cal_src = bench
    bbook = PriceBook({"SPY": bench or cal_src})
    last_px_date = max((ds[-1] for ds in book.dates.values()), default=cohort_dates[-1] if cohort_dates else "")
    if cal_src:
        last_px_date = min(last_px_date, cal_src[-1][0])
    out = {"generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
           "method": "overlapping weekly cohorts, daily NAV, equal weight, capital split into ceil(H/7) sleeves",
           "signals_from": cohort_dates[0] if cohort_dates else None, "prices_to": last_px_date,
           "default_hold": 30, "holds": {}}
    for H in holds:
        sleeves = math.ceil(H / 7)
        res = {"sleeves": sleeves, "strategies": {}}
        calendar: list[str] = []
        b_ds, b_px = bbook.window("SPY", cohort_dates[0], last_px_date) if cohort_dates else ([], [])
        calendar = b_ds
        for key, (label, desc) in STRATEGIES.items():
            port_daily = {d: 0.0 for d in calendar}
            live = {d: 0 for d in calendar}          # cohorts holding positions on each day
            trades, skipped, cohorts_used = [], 0, 0
            for c in cohort_dates:
                exit_ = (_d(c) + timedelta(days=H)).isoformat()
                if exit_ > last_px_date:
                    exit_ = last_px_date            # the newest cohorts are still open: marked to market
                names = baskets[key][c]
                if not names:
                    continue
                daily, tr, sk = _cohort_daily(book, names, c, exit_)
                skipped += sk
                if not tr:
                    continue
                cohorts_used += 1
                sd, sp = bbook.window("SPY", tr[0]["in"], exit_)
                for t in tr:
                    i0 = bisect_left(sd, t["in"]); i1 = bisect_right(sd, t["out"]) - 1
                    t["spy"] = round(sp[i1] / sp[i0] - 1, 5) if bench and sd and 0 <= i0 < len(sp) and i1 > i0 else None
                    t["excess"] = round(t["ret"] - t["spy"], 5) if t["spy"] is not None else None
                    t["cohort"] = c
                    t["open"] = (_d(c) + timedelta(days=H)).isoformat() > last_px_date
                trades += tr
                for d, r in daily.items():
                    if d in port_daily:
                        port_daily[d] += r / sleeves      # each live cohort owns 1/sleeves of capital
                        live[d] += 1
            nav, v = [], 1.0
            for d in calendar:
                v *= 1 + port_daily[d]
                nav.append((d, round(v, 6)))
            trades.sort(key=lambda t: (t["in"], t["t"]))
            st = _stats(nav, trades)
            st["invested"] = round(sum(min(1, live[d] / sleeves) for d in calendar) / len(calendar), 4) if calendar else None
            res["strategies"][key] = {"label": label, "description": desc, "cohorts": cohorts_used,
                                      "skipped_no_price": skipped, "stats": st,
                                      "nav": nav, "trades": trades[-MAX_TRADES:]}
        bnav = [(d, round(p / b_px[0], 6)) for d, p in zip(b_ds, b_px)] if (b_px and bench) else []
        res["benchmark"] = {"label": "SPY (S&P 500)", "nav": bnav, "stats": _stats(bnav, [])} if bnav else None
        unav = universe_index(book, sorted(flags), calendar) if calendar else []
        res["universe"] = {"label": "All tracked names (equal weight)", "nav": unav, "stats": _stats(unav, [])}
        # drop strategies that never traded in this window
        res["strategies"] = {k: v for k, v in res["strategies"].items() if v["stats"].get("n_trades")}
        out["holds"][str(H)] = res
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--flags", default="docs/data/flag_history.json")
    ap.add_argument("--details", default="docs/data/details")
    ap.add_argument("--output", default="docs/data/backtest.json")
    ap.add_argument("--bench-cache", default="data/markets/spy_daily.json")
    a = ap.parse_args(argv)
    flags = json.loads(Path(a.flags).read_text(encoding="utf-8"))
    tickers = set(flags)
    book = PriceBook(load_details(Path(a.details), tickers))
    start = min((e["d"] for rows in flags.values() for e in rows), default="2026-01-01")
    bench = load_benchmark((_d(start) - timedelta(days=10)).isoformat(), Path(a.bench_cache))
    if not bench:
        print("No SPY prices: comparing with the equal-weight universe only", file=sys.stderr)
    res = run(flags, book, bench)
    Path(a.output).write_text(json.dumps(res, separators=(",", ":"), allow_nan=False), encoding="utf-8")
    d = res["holds"][str(res["default_hold"])]
    print(f"backtest: signals from {res['signals_from']}, prices to {res['prices_to']}; "
          + ", ".join(f"{k} {v['stats'].get('total_return', 0):+.1%} ({v['stats'].get('n_trades')} trades)" for k, v in d["strategies"].items())
          + (f"; SPY {d['benchmark']['stats'].get('total_return', 0):+.1%}" if d.get('benchmark') else '')
          + f"; universe {d['universe']['stats'].get('total_return', 0):+.1%}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
