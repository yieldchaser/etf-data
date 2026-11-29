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
FOCUS_FIRST = ("SOXL", "SOXS")
FOCUS_N = 10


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
        full_hi = max(hi52, wk_high) if hi52 is not None else None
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
            "to_high": (close / full_hi - 1) if full_hi else None,
            "aum": float(inst.get("aum_m") or 0),
            "flow": flow_week,
        })

    by_ret = sorted(rows, key=lambda r: r["ret"])
    # Focus list: the semiconductor pair first, then the largest funds by AUM.
    by_t = {r["ticker"]: r for r in rows}
    focus = [by_t[t] for t in FOCUS_FIRST if t in by_t]
    leveraged = [r for r in rows if r["lev"].replace("+", "").lower() not in ("1x", "")]
    for r in sorted(leveraged, key=lambda r: -r["aum"]):
        if len(focus) >= FOCUS_N:
            break
        if r not in focus:
            focus.append(r)
    near_low = sorted([r for r in rows if r["to_low"] is not None and r["to_low"] <= 0.05 and not r["new_low"]],
                      key=lambda r: r["to_low"])
    flows = [r for r in rows if r["flow"] is not None]
    return {
        "week_start": week_start, "last_day": last_day, "count": len(rows),
        "focus": focus,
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


UP, DOWN, AMBER, MUTED, TEXT = "#34d399", "#fb7185", "#fbbf24", "#94a3b8", "#e2e8f0"
MONO = "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace"


def _cell(val: str, color: str = TEXT, align: str = "right", bold: bool = False) -> str:
    return (f"<td style=\"padding:7px 3px; text-align:{align}; white-space:nowrap; font-family:{MONO}; "
            f"font-size:11.5px; color:{color};{' font-weight:700;' if bold else ''} border-bottom:1px solid #1e2638;\">{html.escape(val)}</td>")


def _etf_cell(r: dict) -> str:
    und = html.escape(r["name"][:26])
    lev = html.escape(r["lev"])
    return ("<td style=\"padding:7px 4px; text-align:left; border-bottom:1px solid #1e2638;\">"
            f"<a href=\"{SITE}markets.html?tab=flows&amp;flow={html.escape(r['ticker'])}\" style=\"font-family:{MONO}; font-size:13px; font-weight:800; color:#38bdf8; text-decoration:none;\">{html.escape(r['ticker'])}</a>"
            f" <span style=\"font-size:9.5px; font-weight:700; color:#cbd5e1; background:#1e293b; padding:1px 5px; border-radius:3px;\">{lev}</span>"
            f"<div style=\"font-size:10.5px; color:{MUTED}; margin-top:2px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; max-width:115px;\">{und}</div></td>")


def _signed(v: float | None, fmt) -> tuple[str, str]:
    if v is None:
        return "-", MUTED
    return fmt(v), (UP if v >= 0 else DOWN)


def _section(title: str, accent: str, rows: list[dict], cols: list[tuple[str, callable]], note: str = "", more: int = 0) -> str:
    head = "<th style=\"padding:6px; text-align:left; font-size:9.5px; color:#94a3b8; text-transform:uppercase; letter-spacing:0.05em; border-bottom:1px solid #334155;\">ETF</th>"
    head += "".join(f"<th style=\"padding:6px; text-align:right; white-space:nowrap; font-size:9.5px; color:#94a3b8; text-transform:uppercase; letter-spacing:0.05em; border-bottom:1px solid #334155;\">{html.escape(c)}</th>" for c, _ in cols)
    if rows:
        body = "".join("<tr>" + _etf_cell(r) + "".join(_cell(*fn(r)) for _, fn in cols) + "</tr>" for r in rows)
        table = f"<table role=\"presentation\" width=\"100%\" border=\"0\" cellspacing=\"0\" cellpadding=\"0\"><tr>{head}</tr>{body}</table>"
    else:
        table = f"<div style=\"font-size:12px; color:{MUTED}; padding:6px 0;\">None this week.</div>"
    more_html = f"<div style=\"font-size:11px; color:{MUTED}; margin-top:6px;\">+{more} more</div>" if more > 0 else ""
    note_html = f"<div style=\"font-size:11px; color:{MUTED}; margin:2px 0 8px;\">{html.escape(note)}</div>" if note else "<div style=\"height:6px\"></div>"
    return (f"<tr><td style=\"padding:16px 12px 4px;\">"
            f"<div style=\"border-left:3px solid {accent}; padding-left:8px; font-size:13px; font-weight:800; color:#ffffff; text-transform:uppercase; letter-spacing:0.04em;\">{html.escape(title)}</div>"
            f"{note_html}{table}{more_html}</td></tr>")


def _kpi(label: str, value: str, color: str) -> str:
    return (f"<td style=\"padding:6px 4px; text-align:center; border-right:1px solid #1e2638;\">"
            f"<div style=\"font-family:{MONO}; font-size:17px; font-weight:800; color:{color};\">{html.escape(value)}</div>"
            f"<div style=\"font-size:9px; color:{MUTED}; text-transform:uppercase; letter-spacing:0.05em; margin-top:2px;\">{html.escape(label)}</div></td>")


def render(d: dict) -> tuple[str, str, str]:
    pct = lambda key: (lambda r: _signed(r[key], _pct))  # noqa: E731
    week = ("Week", pct("ret"))
    close = ("Close", lambda r: (f"${r['close']:,.2f}", TEXT))
    flow = ("Week flow", lambda r: _signed(r["flow"], _money))
    to_low = ("vs 52w low", lambda r: (_pct(r["to_low"]) if r["to_low"] is not None else "-", AMBER if (r["to_low"] or 1) <= 0.05 else TEXT))
    to_high = ("vs 52w high", lambda r: (_pct(r["to_high"]) if r["to_high"] is not None else "-", UP if (r["to_high"] or -1) >= -0.02 else TEXT))
    off_low = ("vs week low", lambda r: (_pct(r["off_wk_low"]), AMBER if r["off_wk_low"] <= 0.03 else UP))

    subject = (f"Weekly ETF digest {d['last_day']}: {len(d['at_low'])} at 52w low, "
               f"{len(d['new_lows'])} new lows, {d['up']} up / {d['down']} down")
    cap = lambda rows: (rows[:TOP_N], max(0, len(rows) - TOP_N))  # noqa: E731
    bounced, more_b = cap(d["bounced"])
    highs, more_h = cap(d["new_highs"])
    at_low, more_a = cap(d["at_low"])
    sections = [
        _section("Focus: semis + largest leveraged funds", "#38bdf8", d["focus"], [week, to_low, to_high],
                 "SOXL / SOXS first, then the largest leveraged and inverse funds by assets"),
        _section(f"Still at a 52-week low ({len(d['at_low'])})", DOWN, at_low, [week, off_low, flow],
                 "Set a new 52-week low this week and closed within 3% of it", more_a),
        _section("Closest to a 52-week low", AMBER, d["near_low"], [to_low, week, flow],
                 "Within 5% of the 52-week low, not yet broken"),
        _section("Biggest losers", DOWN, d["losers"], [week, to_low, flow]),
        _section("Biggest gainers", UP, d["gainers"], [week, to_high, flow]),
        _section(f"Hit a new 52-week low, then bounced ({len(d['bounced'])})", AMBER, bounced, [week, off_low, flow],
                 "Ranked by rebound from the week's low", more_b),
        _section(f"New 52-week highs ({len(d['new_highs'])})", UP, highs, [week, to_high, flow], "", more_h),
        _section("Largest weekly inflows", UP, d["inflows"], [flow, week]),
        _section("Largest weekly outflows", DOWN, d["outflows"], [flow, week]),
    ]
    kpis = (_kpi("Up", str(d["up"]), UP) + _kpi("Down", str(d["down"]), DOWN)
            + _kpi("New lows", str(len(d["new_lows"])), AMBER) + _kpi("At low", str(len(d["at_low"])), DOWN)
            + _kpi("New highs", str(len(d["new_highs"])), UP))
    html_body = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta name="color-scheme" content="dark"><meta name="supported-color-schemes" content="dark"><title>Weekly ETF digest</title></head>
<body style="margin:0; padding:0; background-color:#080c14; color:#e2e8f0; font-family:-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;">
<table role="presentation" width="100%" border="0" cellspacing="0" cellpadding="0" style="background-color:#080c14;"><tr><td align="center" style="padding:16px 2px;">
<table role="presentation" width="100%" border="0" cellspacing="0" cellpadding="0" style="max-width:680px; background-color:#0b0f17; border:1px solid #1e2638; border-radius:8px; overflow:hidden;">
<tr><td style="height:4px; background:linear-gradient(90deg, #38bdf8, #22d3ee); line-height:4px; font-size:4px;">&nbsp;</td></tr>
<tr><td style="padding:18px 18px 14px; border-bottom:1px solid #1e2638; background-color:#0f172a;">
  <div style="font-size:16px; font-weight:800; color:#ffffff; letter-spacing:0.04em; text-transform:uppercase;">Conviction Labs &middot; Weekly ETF Digest</div>
  <div style="font-size:11px; font-weight:700; color:#38bdf8; letter-spacing:0.06em; text-transform:uppercase; margin-top:3px;">{d['count']} leveraged &amp; inverse ETFs &middot; week of {d['week_start']} to {d['last_day']}</div>
  <div style="font-size:11px; color:#cbd5e1; margin-top:8px;">Prices and flows as reported &middot; 52-week range uses daily highs and lows</div>
</td></tr>
<tr><td style="padding:10px 12px; background-color:#090d15; border-bottom:1px solid #1e2638;">
  <table role="presentation" width="100%" border="0" cellspacing="0" cellpadding="0" style="table-layout:fixed;"><tr>{kpis}</tr></table>
</td></tr>
{''.join(sections)}
<tr><td style="padding:16px 18px 20px; font-size:12px; color:{MUTED};">
  <a style="color:#38bdf8; text-decoration:none; font-weight:700;" href="{SITE}markets.html?tab=flows">Open Fund Flows</a> &nbsp;&middot;&nbsp;
  <a style="color:#38bdf8; text-decoration:none; font-weight:700;" href="{SITE}markets.html?universe=etfs&amp;tab=holdingperiod">Hold Lab (ETFs)</a>
</td></tr>
</table></td></tr></table></body></html>"""

    lines = [subject, ""]
    for title, key in [("Focus", "focus"), ("Still at a new 52-week low", "at_low"), ("Closest to 52-week low", "near_low"),
                       ("Losers", "losers"), ("Gainers", "gainers"), ("New 52-week low, then bounced", "bounced"),
                       ("New 52-week highs", "new_highs")]:
        lines.append(f"{title}:")
        for r in (d[key] or [])[:TOP_N]:
            gap = f"  {_pct(r['to_low'])} above 52w low" if r.get("to_low") is not None else ""
            lines.append(f"  {r['ticker']:6} {_pct(r['ret']):>8}  {r['name'][:30]} {r['lev']}{gap}")
        if not d[key]:
            lines.append("  none")
        lines.append("")
    return subject, "\n".join(lines), html_body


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
