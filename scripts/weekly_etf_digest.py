#!/usr/bin/env python3
"""Weekly leveraged-ETF digest: the week's movers, 52-week lows/highs and fund flows, by email.

Reads the daily OHLCV for the 160 Fund Flows ETFs (docs/data/flows/etf_history.json), the flow
artifacts (docs/data/flows/<T>.json) and the catalog for names, then emails a one-page summary:

* biggest weekly gainers and losers (last close of this week vs last close of the prior week)
* new 52-week lows / highs set this week (this week's low/high vs the prior 52 weeks' range)
* closest to a 52-week low (within 5%), for next week's watch list
* largest weekly net inflows and outflows, as reported by the source

Prices and flows are shown exactly as stored. Run with --send to email (same SMTP settings as the
MACD alerts), or without it to print the text version.
"""
from __future__ import annotations

import argparse
import datetime as dt
import html
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
FLOWS = ROOT / "docs" / "data" / "flows"
SITE = "https://yieldchaser.github.io/etf-data/"
TOP_N = 10


def _money(v: float) -> str:
    a = abs(v)
    s = f"${a / 1e9:.2f}B" if a >= 1e9 else f"${a / 1e6:.1f}M" if a >= 1e6 else f"${a / 1e3:.0f}K"
    return ("+" if v >= 0 else "-") + s


def _pct(v: float) -> str:
    return f"{v * 100:+.1f}%"


def build_digest() -> dict:
    history = json.loads((FLOWS / "etf_history.json").read_text(encoding="utf-8"))["history"]
    catalog = {i["ticker"]: i for i in json.loads((FLOWS / "catalog.json").read_text(encoding="utf-8"))["instruments"]}
    last_day = max(bars[-1]["d"] for bars in history.values() if bars)
    week_start = (dt.date.fromisoformat(last_day) - dt.timedelta(days=dt.date.fromisoformat(last_day).weekday())).isoformat()

    rows = []
    for ticker, bars in history.items():
        bars = [b for b in bars if b.get("c") and b.get("h") and b.get("l")]
        if len(bars) < 30 or bars[-1]["d"] < week_start:
            continue
        week = [b for b in bars if b["d"] >= week_start]
        before = [b for b in bars if b["d"] < week_start]
        if not week or not before:
            continue
        prior_close = before[-1]["c"]
        close = week[-1]["c"]
        year_ago = (dt.date.fromisoformat(week_start) - dt.timedelta(days=365)).isoformat()
        prior_year = [b for b in before if b["d"] >= year_ago]
        if len(prior_year) < 120:          # not enough history for a meaningful 52-week range
            prior_year = []
        wk_low, wk_high = min(b["l"] for b in week), max(b["h"] for b in week)
        lo52 = min(b["l"] for b in prior_year) if prior_year else None
        hi52 = max(b["h"] for b in prior_year) if prior_year else None
        full_lo = min(lo52, wk_low) if lo52 is not None else None
        inst = catalog.get(ticker, {})
        flow_week = None
        fpath = FLOWS / f"{ticker}.json"
        if fpath.exists():
            frows = json.loads(fpath.read_text(encoding="utf-8")).get("data") or []
            vals = [r.get("usd_flow") for r in frows if r.get("date", "") >= week_start and r.get("usd_flow") is not None]
            flow_week = float(sum(vals)) if vals else None
        rows.append({
            "ticker": ticker,
            "name": inst.get("underlying") or inst.get("fund_name") or ticker,
            "lev": inst.get("leverage", ""),
            "ret": close / prior_close - 1,
            "close": close,
            "new_low": lo52 is not None and wk_low < lo52,
            "new_high": hi52 is not None and wk_high > hi52,
            "to_low": (close / full_lo - 1) if full_lo else None,
            "off_wk_low": close / wk_low - 1,
            "flow": flow_week,
        })

    by_ret = sorted(rows, key=lambda r: r["ret"])
    near_low = sorted([r for r in rows if r["to_low"] is not None and r["to_low"] <= 0.05 and not r["new_low"]],
                      key=lambda r: r["to_low"])
    flows = [r for r in rows if r["flow"] is not None]
    return {
        "week_start": week_start, "last_day": last_day, "count": len(rows),
        "gainers": by_ret[::-1][:TOP_N], "losers": by_ret[:TOP_N],
        "new_lows": sorted([r for r in rows if r["new_low"]], key=lambda r: r["ret"]),
        "at_low": sorted([r for r in rows if r["new_low"] and r["off_wk_low"] <= 0.03], key=lambda r: r["ret"]),
        "bounced": sorted([r for r in rows if r["new_low"] and r["off_wk_low"] > 0.03], key=lambda r: -r["off_wk_low"]),
        "new_highs": sorted([r for r in rows if r["new_high"]], key=lambda r: -r["ret"]),
        "near_low": near_low[:TOP_N],
        "inflows": sorted(flows, key=lambda r: -r["flow"])[:5],
        "outflows": sorted(flows, key=lambda r: r["flow"])[:5],
        "up": sum(r["ret"] > 0 for r in rows), "down": sum(r["ret"] < 0 for r in rows),
    }


def _table(title: str, rows: list[dict], cols: list[tuple[str, callable]], color: str = "#e5e7eb") -> str:
    if not rows:
        return f"<h3 style='color:{color};font:600 14px sans-serif;margin:18px 0 6px'>{html.escape(title)}</h3><p style='color:#9ca3af;font:13px sans-serif;margin:0'>None this week.</p>"
    head = "".join(f"<th style='text-align:{'left' if i < 2 else 'right'};padding:4px 8px;color:#9ca3af;font:600 11px sans-serif;border-bottom:1px solid #374151'>{html.escape(c)}</th>" for i, (c, _) in enumerate(cols))
    body = ""
    for r in rows:
        tds = ""
        for i, (_, fn) in enumerate(cols):
            val, tone = fn(r)
            tds += f"<td style='text-align:{'left' if i < 2 else 'right'};padding:4px 8px;color:{tone};font:13px ui-monospace,monospace;border-bottom:1px solid #1f2937'>{html.escape(val)}</td>"
        body += f"<tr>{tds}</tr>"
    return (f"<h3 style='color:{color};font:600 14px sans-serif;margin:18px 0 6px'>{html.escape(title)}</h3>"
            f"<table style='border-collapse:collapse;width:100%;max-width:640px'><tr>{head}</tr>{body}</table>")


def render(d: dict) -> tuple[str, str, str]:
    up, dn = "#34d399", "#fb7185"
    tick = ("ETF", lambda r: (r["ticker"], "#22d3ee"))
    name = ("Underlying", lambda r: (f"{r['name'][:28]} {r['lev']}".strip(), "#d1d5db"))
    wk = ("Week", lambda r: (_pct(r["ret"]), up if r["ret"] >= 0 else dn))
    close = ("Close", lambda r: (f"${r['close']:,.2f}", "#d1d5db"))
    lowgap = ("Above 52w low", lambda r: (_pct(r["to_low"]) if r["to_low"] is not None else "-", "#fbbf24"))
    offlow = ("Close vs week low", lambda r: (_pct(r["off_wk_low"]), up if r["off_wk_low"] >= 0.10 else "#fbbf24"))
    flow = ("Week flow", lambda r: (_money(r["flow"]) if r["flow"] is not None else "-", up if (r["flow"] or 0) >= 0 else dn))
    subject = (f"Weekly ETF digest {d['last_day']}: {len(d['new_lows'])} new 52w lows, "
               f"{len(d['new_highs'])} new highs, {d['up']} up / {d['down']} down")
    parts = [
        f"<div style='background:#0b0f14;padding:18px;color:#e5e7eb'>",
        f"<h2 style='color:#22d3ee;font:600 18px sans-serif;margin:0'>Weekly leveraged-ETF digest</h2>",
        f"<p style='color:#9ca3af;font:13px sans-serif;margin:4px 0 0'>Week of {d['week_start']} to {d['last_day']} · {d['count']} ETFs · "
        f"{d['up']} up, {d['down']} down · prices and flows as reported</p>",
        _table(f"Still at the low: new 52-week low, closed within 3% of it ({len(d['at_low'])})", d["at_low"], [tick, name, wk, offlow, close, flow], dn),
        _table(f"Hit a new 52-week low, then bounced ({len(d['bounced'])})", d["bounced"], [tick, name, wk, offlow, close], "#fbbf24"),
        _table(f"Closest to a 52-week low (within 5%)", d["near_low"], [tick, name, lowgap, wk, close], "#fbbf24"),
        _table("Biggest losers this week", d["losers"], [tick, name, wk, close, flow], dn),
        _table("Biggest gainers this week", d["gainers"], [tick, name, wk, close, flow], up),
        _table(f"New 52-week highs ({len(d['new_highs'])})", d["new_highs"], [tick, name, wk, close, flow], up),
        _table("Largest weekly inflows", d["inflows"], [tick, name, flow, wk], up),
        _table("Largest weekly outflows", d["outflows"], [tick, name, flow, wk], dn),
        f"<p style='font:13px sans-serif;margin:18px 0 0'><a style='color:#22d3ee' href='{SITE}markets.html?tab=flows'>Open Fund Flows</a> · "
        f"<a style='color:#22d3ee' href='{SITE}markets.html?universe=etfs&tab=holdingperiod'>Hold Lab (ETFs)</a></p>",
        "</div>",
    ]
    lines = [subject, ""]
    for title, key in [("Still at a new 52-week low", "at_low"), ("New 52-week low, then bounced", "bounced"), ("Closest to 52-week low", "near_low"),
                       ("Losers", "losers"), ("Gainers", "gainers"), ("New 52-week highs", "new_highs")]:
        lines.append(f"{title}:")
        for r in d[key] or []:
            gap = f"  {_pct(r['to_low'])} above low" if key == "near_low" else ""
            lines.append(f"  {r['ticker']:6} {_pct(r['ret']):>8}  {r['name'][:30]} {r['lev']}{gap}")
        if not d[key]:
            lines.append("  none")
        lines.append("")
    return subject, "\n".join(lines), "".join(parts)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--recipient", default="")
    args = ap.parse_args()
    subject, text, html_body = render(build_digest())
    if not args.send:
        print(text)
        return 0
    from scripts.build_macd_scanner import send_email_alert  # noqa: PLC0415 - reuse the alert mailer
    ok = send_email_alert(subject, text, html_body, args.recipient or os.environ.get("ALERT_EMAIL_RECIPIENT", ""))
    print(("sent: " if ok else "NOT sent: ") + subject)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
