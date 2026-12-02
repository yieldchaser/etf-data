#!/usr/bin/env python3
"""Weekly leveraged-ETF digest: the week's movers, 52-week lows/highs and fund flows, by email.

Reads the daily OHLCV for the 161 Fund Flows ETFs (docs/data/flows/etf_history.json), the flow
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
import re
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


_TICKER_PAREN = re.compile(r"^[A-Z0-9.\-]{1,6}$")


def fund_label(underlying: str, leverage: str) -> str:
    """'Long 3x Semiconductors' / 'Short 3x Semiconductors' / 'Bitcoin (Spot)' for 1x.

    Keeps factual parentheses (tickers such as '(NVDA)', '(Spot)') and drops editorial tags from the
    catalog such as '(Cycle Downturn)' or '(Single-Stock Tactical Short)'.
    """
    def _keep(m: re.Match) -> str:
        inner = m.group(1).strip()
        return f" ({inner})" if _TICKER_PAREN.match(inner) or inner == "Spot" else ""
    base = re.sub(r"\s*\(([^)]*)\)", _keep, underlying or "").strip()
    base = re.sub(r"^(Long|Short|Inverse|Bull|Bear)\s+", "", base, flags=re.I)   # direction comes from leverage
    if len(base) > 34:                                                           # shorten at a word boundary
        base = base[:34].rsplit(" ", 1)[0].rstrip(" -/,")
    lev = (leverage or "").strip().lower().replace("x", "")
    try:
        lv = float(lev)
    except ValueError:
        return base
    if lv == 1:
        return base
    mag = f"{abs(lv):g}x"
    return f"{'Short' if lv < 0 else 'Long'} {mag} {base}"


def week_swings(week: list[dict], prior_close: float | None = None) -> tuple[float, float]:
    """This week's largest rise from a close to a later higher close, and largest fall to a later lower close.

    Starts from last week's final close (as the week's return does), so a Monday gap is included.

    Closing prices only: intraday highs/lows of thin funds include stray prints, and daily bars do not
    say whether a day's high came before its low.
    """
    up = dn = 0.0
    lo = hi = prior_close
    for b in week:
        c = b["c"]
        if lo is not None:
            up = max(up, c / lo - 1)
            dn = min(dn, c / hi - 1)
        lo = c if lo is None else min(lo, c)
        hi = c if hi is None else max(hi, c)
    return up, dn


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
        swing_up, swing_dn = week_swings(week, prior_close)
        lo52 = min(b["l"] for b in prior_year) if prior_year else None
        hi52 = max(b["h"] for b in prior_year) if prior_year else None
        full_lo = min(lo52, wk_low) if lo52 is not None else None
        full_hi = max(hi52, wk_high) if hi52 is not None else None
        inst = catalog.get(ticker, {})
        flow_week = None
        flow_last = ""
        fpath = FLOWS / f"{ticker}.json"
        if fpath.exists():
            frows = json.loads(fpath.read_text(encoding="utf-8")).get("data") or []
            # Latest five reported days (sources report with different lags, so a calendar-week sum
            # would cover different spans per fund).
            wk_rows = [r for r in frows if r.get("date", "") <= last_day and r.get("usd_flow") is not None][-5:]
            flow_week = float(sum(r["usd_flow"] for r in wk_rows)) if wk_rows else None
            flow_last = wk_rows[-1]["date"] if wk_rows else ""
        rows.append({
            "ticker": ticker,
            "name": fund_label(inst.get("underlying") or inst.get("fund_name") or ticker, inst.get("leverage", "")),
            "lev": inst.get("leverage", ""),
            "ret": close / prior_close - 1,
            "close": close,
            "new_low": lo52 is not None and wk_low < lo52,
            "new_high": hi52 is not None and wk_high > hi52,
            "to_low": (close / full_lo - 1) if full_lo else None,
            "off_wk_low": close / wk_low - 1,
            "swing_up": swing_up,
            "swing_dn": swing_dn,
            "to_high": (close / full_hi - 1) if full_hi else None,
            "aum": float(inst.get("aum_m") or 0),
            "flow": flow_week,
            "flow_last": flow_last,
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
    flow_through = max((r["flow_last"] for r in rows if r.get("flow_last")), default="")
    return {
        "week_start": week_start, "last_day": last_day, "count": len(rows),
        "focus": focus,
        "flow_through": flow_through,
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
    return (f"<td style=\"padding:7px 2px; text-align:{align}; white-space:nowrap; font-family:{MONO}; "
            f"font-size:11.5px; color:{color};{' font-weight:700;' if bold else ''} border-bottom:1px solid #1e2638;\">{html.escape(val)}</td>")


def _etf_cell(r: dict) -> str:
    und = html.escape(r["name"])
    return ("<td style=\"padding:7px 4px; text-align:left; border-bottom:1px solid #1e2638;\">"
            f"<a href=\"{SITE}markets.html?tab=flows&amp;flow={html.escape(r['ticker'])}\" style=\"font-family:{MONO}; font-size:13px; font-weight:800; color:#38bdf8; text-decoration:none;\">{html.escape(r['ticker'])}</a>"
            f"<div style=\"font-size:10.5px; color:{MUTED}; margin-top:2px; white-space:normal; line-height:1.3; max-width:108px;\">{und}</div></td>")


def _signed(v: float | None, fmt) -> tuple[str, str]:
    if v is None:
        return "-", MUTED
    return fmt(v), (UP if v >= 0 else DOWN)


def _section(title: str, accent: str, rows: list[dict], cols: list[tuple[str, callable]], note: str = "", more: int = 0) -> str:
    head = "<th style=\"padding:6px 4px; text-align:left; vertical-align:bottom; font-size:9.5px; color:#94a3b8; text-transform:uppercase; letter-spacing:0.05em; border-bottom:1px solid #334155;\">ETF</th>"
    head += "".join(f"<th style=\"padding:6px 3px; text-align:right; vertical-align:bottom; line-height:1.25; font-size:9.5px; color:#94a3b8; text-transform:uppercase; letter-spacing:0.05em; border-bottom:1px solid #334155;\">{html.escape(c)}</th>" for c, _ in cols)
    if rows:
        body = "".join("<tr>" + _etf_cell(r) + "".join(_cell(*fn(r)) for _, fn in cols) + "</tr>" for r in rows)
        table = f"<table role=\"presentation\" width=\"100%\" border=\"0\" cellspacing=\"0\" cellpadding=\"0\"><tr>{head}</tr>{body}</table>"
    else:
        table = f"<div style=\"font-size:12px; color:{MUTED}; padding:6px 0;\">None this week.</div>"
    more_html = f"<div style=\"font-size:11px; color:{MUTED}; margin-top:6px;\">+{more} more</div>" if more > 0 else ""
    note_html = f"<div style=\"font-size:11px; color:{MUTED}; margin:2px 0 8px;\">{html.escape(note)}</div>" if note else "<div style=\"height:6px\"></div>"
    return (f"<tr><td style=\"padding:16px 8px 4px; background-color:#0b0f17;\">"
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
    flow = ("5D flow", lambda r: _signed(r["flow"], _money))
    to_low = ("vs 52w low", lambda r: (_pct(r["to_low"]) if r["to_low"] is not None else "-", AMBER if (r["to_low"] or 1) <= 0.05 else TEXT))
    to_high = ("vs 52w high", lambda r: (_pct(r["to_high"]) if r["to_high"] is not None else "-", UP if (r["to_high"] or -1) >= -0.02 else TEXT))
    swing_up = ("Low→High", lambda r: _signed(r["swing_up"], _pct))
    swing_dn = ("High→Low", lambda r: _signed(r["swing_dn"], _pct))
    off_low = ("vs week low", lambda r: (_pct(r["off_wk_low"]), AMBER if r["off_wk_low"] <= 0.03 else UP))

    subject = (f"Weekly ETF digest {d['last_day']}: {len(d['at_low'])} at 52w low, "
               f"{len(d['new_lows'])} new lows, {d['up']} up / {d['down']} down")
    cap = lambda rows: (rows[:TOP_N], max(0, len(rows) - TOP_N))  # noqa: E731
    bounced, more_b = cap(d["bounced"])
    highs, more_h = cap(d["new_highs"])
    at_low, more_a = cap(d["at_low"])
    sections = [
        _section("Key ETFs", "#38bdf8", d["focus"], [week, swing_up, swing_dn, to_low]),
        _section("Biggest gainers", UP, d["gainers"], [week, swing_up, to_high]),
        _section(f"New 52-week highs ({len(d['new_highs'])})", UP, highs, [week, to_high, flow], more=more_h),
        _section("Largest 5-day inflows", UP, d["inflows"], [flow, week]),
        _section(f"New 52-week low, then rebounded ({len(d['bounced'])})", AMBER, bounced, [week, off_low, flow], more=more_b),
        _section("Largest 5-day outflows", DOWN, d["outflows"], [flow, week]),
        _section("Within 5% of a 52-week low", AMBER, d["near_low"], [to_low, week, flow]),
        _section(f"At a 52-week low ({len(d['at_low'])})", DOWN, at_low, [week, off_low, flow], more=more_a),
        _section("Biggest losers", DOWN, d["losers"], [week, swing_dn, to_low]),
    ]
    kpis = (_kpi("Up", str(d["up"]), UP) + _kpi("Down", str(d["down"]), DOWN)
            + _kpi("New lows", str(len(d["new_lows"])), AMBER) + _kpi("At low", str(len(d["at_low"])), DOWN)
            + _kpi("New highs", str(len(d["new_highs"])), UP))
    html_body = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta name="color-scheme" content="dark"><meta name="supported-color-schemes" content="dark"><title>Weekly ETF digest</title>
<style>
  body {{ margin: 0; padding: 0; background-color: #080c14; color: #e2e8f0;
         font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; -webkit-font-smoothing: antialiased; }}
  table {{ border-collapse: collapse; }}
</style></head>
<body style="margin:0; padding:0; background-color:#080c14; color:#e2e8f0;">
<table role="presentation" width="100%" border="0" cellspacing="0" cellpadding="0" style="background-color:#080c14; width:100%;"><tr><td align="center" style="padding:16px 2px;">
<table role="presentation" width="100%" border="0" cellspacing="0" cellpadding="0" style="max-width:680px; background-color:#0b0f17; border:1px solid #1e2638; border-radius:8px; overflow:hidden;">
<tr><td style="height:4px; background:linear-gradient(90deg, #38bdf8, #22d3ee); line-height:4px; font-size:4px;">&nbsp;</td></tr>
<tr><td style="padding:18px 18px 14px; border-bottom:1px solid #1e2638; background-color:#0f172a;">
  <div style="font-size:16px; font-weight:800; color:#ffffff; letter-spacing:0.04em; text-transform:uppercase;">Conviction Labs &middot; Weekly ETF Digest</div>
  <div style="font-size:11px; font-weight:700; color:#38bdf8; letter-spacing:0.06em; text-transform:uppercase; margin-top:3px;">{d['count']} ETFs &middot; week of {d['week_start']} to {d['last_day']}</div>
</td></tr>
<tr><td style="padding:10px 12px; background-color:#090d15; border-bottom:1px solid #1e2638;">
  <table role="presentation" width="100%" border="0" cellspacing="0" cellpadding="0" style="table-layout:fixed;"><tr>{kpis}</tr></table>
</td></tr>
{''.join(sections)}
<tr><td style="padding:16px 18px 20px; font-size:12px; color:{MUTED}; background-color:#0b0f17;">
  <a style="color:#38bdf8; text-decoration:none; font-weight:700;" href="{SITE}markets.html?tab=flows">Open Fund Flows</a> &nbsp;&middot;&nbsp;
  <a style="color:#38bdf8; text-decoration:none; font-weight:700;" href="{SITE}markets.html?universe=etfs&amp;tab=holdingperiod">Hold Lab (ETFs)</a>
</td></tr>
</table></td></tr></table></body></html>"""

    lines = [subject, ""]
    for title, key in [("Key ETFs", "focus"), ("Gainers", "gainers"), ("New 52-week highs", "new_highs"),
                       ("New 52-week low, then rebounded", "bounced"), ("Within 5% of a 52-week low", "near_low"),
                       ("At a 52-week low", "at_low"), ("Losers", "losers")]:
        lines.append(f"{title}:")
        for r in (d[key] or [])[:TOP_N]:
            gap = f"  {_pct(r['to_low'])} above 52w low" if r.get("to_low") is not None else ""
            lines.append(f"  {r['ticker']:6} {_pct(r['ret']):>8}  low→high {_pct(r['swing_up'])}  high→low {_pct(r['swing_dn'])}  {r['name'][:34]}{gap}")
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
