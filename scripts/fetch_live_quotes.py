#!/usr/bin/env python3
"""Fast parallel live ETF quote fetcher using Yahoo Finance v8 Chart API.

Reads the curated ETF universe from `docs/data/flows/catalog.json`, fetches
live RTH and 23/5 extended-hours quotes in parallel via the Yahoo v8 chart
endpoint, applies split-safety quarantine checks, and writes a compact JSON
snapshot atomically to `docs/data/live/etf_quotes.json`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import math
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.build_macd_scanner import (  # noqa: E402
    EXTENDED_SESSIONS,
    NY_TZ,
    _atomic_write_json,
    _utcnow,
    get_market_session,
    get_trading_session_date,
)

DEFAULT_CATALOG_PATH = REPO_ROOT / "docs" / "data" / "flows" / "catalog.json"
DEFAULT_OUTPUT_PATH = REPO_ROOT / "docs" / "data" / "live" / "etf_quotes.json"

YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_NON_STOCK_UNDERLYINGS = {"NDX", "SPX", "RUT", "DJIA", "SEMIS", "BTC", "ETH", "GOLD"}


def _safe_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f):
        return None
    return f


def _round_px(val: float | None) -> float | None:
    if val is None:
        return None
    return round(val, 2 if abs(val) >= 10.0 else 4)


def load_catalog_tickers(catalog_path: Path, retries: int = 3, delay_s: float = 0.2) -> list[str]:
    """Read catalog tickers safely without failing if catalog.json is mid-update."""
    for attempt in range(retries):
        if not catalog_path.is_file():
            if attempt < retries - 1:
                time.sleep(delay_s)
                continue
            return []
        try:
            raw = catalog_path.read_text(encoding="utf-8")
            if not raw.strip():
                raise ValueError("empty catalog file")
            data = json.loads(raw)
            instruments = data.get("instruments", []) if isinstance(data, dict) else []
            seen: set[str] = set()
            tickers: list[str] = []
            for inst in instruments:
                if not isinstance(inst, dict):
                    continue
                tk = str(inst.get("ticker", "")).strip().upper()
                if tk and tk not in seen:
                    seen.add(tk)
                    tickers.append(tk)
            return tickers
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            if attempt < retries - 1:
                time.sleep(delay_s)
                continue
            print(f"[Live Quotes] Warning: unable to parse catalog at {catalog_path}: {exc}", file=sys.stderr)
            return []
    return []


def _fetch_chart_json(
    ticker: str,
    range_str: str = "1mo",
    interval: str = "1d",
    include_prepost: bool = True,
    events: str = "splits",
    timeout: float = 8.0,
) -> dict[str, Any] | None:
    """Fetch raw Yahoo Finance v8 chart JSON for a single symbol."""
    params: dict[str, str] = {
        "range": range_str,
        "interval": interval,
        "includePrePost": "true" if include_prepost else "false",
    }
    if events:
        params["events"] = events
    url = YAHOO_CHART_URL.format(symbol=urllib.parse.quote(ticker)) + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if getattr(resp, "status", 200) >= 400:
                return None
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, ValueError, json.JSONDecodeError):
        return None


def _extract_chart_result(payload: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    chart = payload.get("chart")
    if not isinstance(chart, dict) or chart.get("error"):
        return None
    results = chart.get("result")
    if not isinstance(results, list) or not results:
        return None
    res = results[0]
    return res if isinstance(res, dict) else None


def _is_quote_split_mismatch(
    ticker: str,
    prev_close: float,
    price: float,
    result_1d: dict[str, Any],
    trade_date: dt.date,
    timeout: float = 8.0,
) -> bool:
    """Detect unadjusted split jumps (>=2.95x / <=0.35x or recent split event mismatch)."""
    if prev_close <= 0 or price <= 0 or not math.isfinite(prev_close) or not math.isfinite(price):
        return False
    ratio = price / prev_close
    if 0.55 < ratio < 1.80:
        return False

    # 1. Check split events embedded in the Yahoo v8 chart payload
    splits_map = ((result_1d.get("events") or {}).get("splits")) or {}
    if isinstance(splits_map, dict):
        for ev in splits_map.values():
            if not isinstance(ev, dict):
                continue
            ts_ev = _safe_float(ev.get("date"))
            num = _safe_float(ev.get("numerator"))
            den = _safe_float(ev.get("denominator"))
            if ts_ev and num and den and den > 0:
                s_date = dt.datetime.fromtimestamp(ts_ev, tz=dt.timezone.utc).astimezone(NY_TZ).date()
                factor = num / den
                if abs((trade_date - s_date).days) <= 3 and factor > 0 and factor != 1.0:
                    if (factor < 1.0 and ratio > 1.5) or (factor > 1.0 and ratio < 0.7):
                        return True

    if 0.35 < ratio < 2.95:
        return False

    # 2. Extreme ratio (>=2.95x or <=0.35x): cross-check single-stock underlying when mapped
    try:
        from scripts.etf_taxonomy import TAXONOMY_MAP
    except ImportError:
        TAXONOMY_MAP = {}

    und_entry = TAXONOMY_MAP.get(ticker)
    und_symbol = und_entry[0] if isinstance(und_entry, (tuple, list)) and und_entry else None
    if (
        und_symbol
        and isinstance(und_symbol, str)
        and und_symbol.isalpha()
        and 1 <= len(und_symbol) <= 5
        and und_symbol not in _NON_STOCK_UNDERLYINGS
    ):
        und_payload = _fetch_chart_json(und_symbol, range_str="5d", interval="1d", include_prepost=True, events="", timeout=timeout)
        und_res = _extract_chart_result(und_payload)
        if und_res:
            und_meta = und_res.get("meta") or {}
            und_curr = _safe_float(
                und_meta.get("preMarketPrice")
                or und_meta.get("postMarketPrice")
                or und_meta.get("regularMarketPrice")
            )
            und_prev = _safe_float(
                und_meta.get("regularMarketPreviousClose")
                or und_meta.get("previousClose")
                or und_meta.get("chartPreviousClose")
            )
            if und_curr and und_prev and und_prev > 0:
                und_ratio = und_curr / und_prev
                if und_ratio >= 1.45 or und_ratio <= 0.55:
                    return False
                return True

    return True


def _parse_bars(
    result: dict[str, Any],
    session_rollover: bool = False,
) -> list[tuple[int, dt.date, float | None, float | None, float | None, float, float | None]]:
    """Parse Yahoo v8 chart timestamps + OHLCV arrays into clean rows."""
    timestamps = result.get("timestamp") or []
    quote_list = ((result.get("indicators") or {}).get("quote") or [])
    q = quote_list[0] if quote_list and isinstance(quote_list[0], dict) else {}
    opens = q.get("open") or []
    highs = q.get("high") or []
    lows = q.get("low") or []
    closes = q.get("close") or []
    volumes = q.get("volume") or []

    rows: list[tuple[int, dt.date, float | None, float | None, float | None, float, float | None]] = []
    for i, raw_ts in enumerate(timestamps):
        ts_val = _safe_float(raw_ts)
        c_val = _safe_float(closes[i]) if i < len(closes) else None
        if ts_val is None or c_val is None or c_val <= 0:
            continue
        dt_ny = dt.datetime.fromtimestamp(ts_val, tz=dt.timezone.utc).astimezone(NY_TZ)
        bar_dt = get_trading_session_date(dt_ny) if session_rollover else dt_ny.date()
        o_val = _safe_float(opens[i]) if i < len(opens) else None
        h_val = _safe_float(highs[i]) if i < len(highs) else None
        l_val = _safe_float(lows[i]) if i < len(lows) else None
        v_val = _safe_float(volumes[i]) if i < len(volumes) else None
        rows.append((int(ts_val), bar_dt, o_val, h_val, l_val, c_val, v_val))
    return rows


def fetch_ticker_quote(
    ticker: str,
    session_code: str,
    trade_date: dt.date,
    timeout: float = 8.0,
) -> dict[str, Any] | None:
    """Fetch and normalize a single ETF's live quote from Yahoo v8 chart API."""
    payload_1d = _fetch_chart_json(
        ticker,
        range_str="1mo",
        interval="1d",
        include_prepost=True,
        events="splits",
        timeout=timeout,
    )
    res_1d = _extract_chart_result(payload_1d)
    if res_1d is None:
        # Retry with shorter 5d window before giving up
        payload_1d = _fetch_chart_json(
            ticker,
            range_str="5d",
            interval="1d",
            include_prepost=True,
            events="splits",
            timeout=timeout,
        )
        res_1d = _extract_chart_result(payload_1d)
    if res_1d is None:
        return None

    meta = res_1d.get("meta") or {}
    bars_1d = _parse_bars(res_1d)

    # Prior completed session close (strictly before current 23/5 trade_date)
    prior_bars = [b for b in bars_1d if b[1] < trade_date]
    today_bars = [b for b in bars_1d if b[1] == trade_date]

    prev_close: float | None = None
    if prior_bars:
        prev_close = prior_bars[-1][5]
    if prev_close is None or prev_close <= 0:
        prev_close = _safe_float(
            meta.get("regularMarketPreviousClose")
            or meta.get("previousClose")
            or meta.get("chartPreviousClose")
        )
    if prev_close is None and bars_1d:
        prev_close = bars_1d[-1][5]

    # 20-day average daily volume from completed sessions
    prior_vols = [b[6] for b in prior_bars if b[6] is not None and b[6] > 0][-20:]
    if not prior_vols:
        prior_vols = [b[6] for b in bars_1d if b[6] is not None and b[6] > 0][-20:]
    avg_vol_20d: int | None = int(round(sum(prior_vols) / len(prior_vols))) if prior_vols else None

    reg_price = _safe_float(meta.get("regularMarketPrice")) or (bars_1d[-1][5] if bars_1d else None)
    reg_open = _safe_float(meta.get("regularMarketOpen")) or (today_bars[-1][2] if today_bars else None)
    reg_high = _safe_float(meta.get("regularMarketDayHigh")) or (today_bars[-1][3] if today_bars else None)
    reg_low = _safe_float(meta.get("regularMarketDayLow")) or (today_bars[-1][4] if today_bars else None)
    reg_vol = _safe_float(meta.get("regularMarketVolume")) or (today_bars[-1][6] if today_bars else None)
    reg_ts = _safe_float(meta.get("regularMarketTime")) or (float(bars_1d[-1][0]) if bars_1d else None)

    reg_ts_date: dt.date | None = None
    if reg_ts:
        try:
            reg_dt_ny = dt.datetime.fromtimestamp(reg_ts, tz=dt.timezone.utc).astimezone(NY_TZ)
            reg_ts_date = get_trading_session_date(reg_dt_ny)
        except Exception:
            reg_ts_date = None

    price = reg_price
    if session_code in ("OVERNIGHT", "PRE_MARKET") and reg_ts_date != trade_date:
        open_px = None
        high_px = None
        low_px = None
        volume = None
    else:
        open_px = reg_open
        high_px = reg_high
        low_px = reg_low
        volume = reg_vol
    ts_val = reg_ts

    def _is_ts_current(raw_ts: float | None) -> bool:
        if raw_ts is None:
            return True
        try:
            dt_ny = dt.datetime.fromtimestamp(raw_ts, tz=dt.timezone.utc).astimezone(NY_TZ)
            return get_trading_session_date(dt_ny) == trade_date
        except Exception:
            return False

    # Extended-hours price resolution across OVERNIGHT, PRE_MARKET, POST_MARKET
    if session_code in EXTENDED_SESSIONS:
        ext_px: float | None = None
        ext_ts: float | None = None
        pre_px = _safe_float(meta.get("preMarketPrice"))
        pre_ts = _safe_float(meta.get("preMarketTime"))
        post_px = _safe_float(meta.get("postMarketPrice"))
        post_ts = _safe_float(meta.get("postMarketTime"))

        if session_code == "PRE_MARKET" and pre_px and pre_px > 0 and _is_ts_current(pre_ts):
            ext_px, ext_ts = pre_px, pre_ts
        elif session_code == "POST_MARKET" and post_px and post_px > 0 and _is_ts_current(post_ts):
            ext_px, ext_ts = post_px, post_ts
        elif session_code == "OVERNIGHT":
            # Only trust meta pre/post price if its timestamp is in the active overnight window (>= 21:00 ET)
            overnight_candidates = []
            for p_x, t_s in ((pre_px, pre_ts), (post_px, post_ts)):
                if p_x and p_x > 0 and t_s:
                    dt_ny = dt.datetime.fromtimestamp(t_s, tz=dt.timezone.utc).astimezone(NY_TZ)
                    if get_trading_session_date(dt_ny) == trade_date and (dt_ny.hour >= 21 or dt_ny.hour < 4):
                        overnight_candidates.append((t_s, p_x))
            if overnight_candidates:
                overnight_candidates.sort()
                ext_ts, ext_px = overnight_candidates[-1]

        # Fetch 1m includePrePost=true when extended quote is missing OR extended session volume needs 1m bars
        need_1m_quote = ext_px is None or ext_px <= 0
        need_1m_vol = session_code in ("OVERNIGHT", "PRE_MARKET") and volume is None
        if need_1m_quote or need_1m_vol:
            payload_1m = _fetch_chart_json(
                ticker,
                range_str="1d",
                interval="1m",
                include_prepost=True,
                events="",
                timeout=timeout,
            )
            res_1m = _extract_chart_result(payload_1m)
            if res_1m:
                bars_1m = _parse_bars(res_1m, session_rollover=True)
                sess_1m = [b for b in bars_1m if b[1] == trade_date]
                if sess_1m:
                    last_1m = sess_1m[-1]
                    if need_1m_quote or float(last_1m[0]) > (ext_ts or 0):
                        ext_px = last_1m[5]
                        ext_ts = float(last_1m[0])
                    if session_code in ("OVERNIGHT", "PRE_MARKET"):
                        open_px = sess_1m[0][2] or sess_1m[0][5]
                        highs_1m = [b[3] if b[3] is not None else b[5] for b in sess_1m]
                        lows_1m = [b[4] if b[4] is not None else b[5] for b in sess_1m]
                        high_px = max(highs_1m) if highs_1m else ext_px
                        low_px = min(lows_1m) if lows_1m else ext_px
                        vols_1m = [b[6] for b in sess_1m if b[6] is not None and b[6] >= 0]
                        if vols_1m:
                            volume = sum(vols_1m)

        if ext_px is not None and ext_px > 0:
            price = ext_px
            if ext_ts is not None:
                ts_val = ext_ts
    elif price is None or price <= 0:
        payload_1m = _fetch_chart_json(
            ticker,
            range_str="1d",
            interval="1m",
            include_prepost=True,
            events="",
            timeout=timeout,
        )
        res_1m = _extract_chart_result(payload_1m)
        if res_1m:
            bars_1m = _parse_bars(res_1m, session_rollover=True)
            sess_1m = [b for b in bars_1m if b[1] == trade_date]
            if sess_1m:
                price = sess_1m[-1][5]
                ts_val = float(sess_1m[-1][0])

    if price is None or price <= 0:
        return None

    # Split-safety quarantine check
    split_pending = False
    if prev_close is not None and prev_close > 0:
        split_pending = _is_quote_split_mismatch(
            ticker, prev_close, price, res_1d, trade_date=trade_date, timeout=timeout
        )

    if split_pending and prev_close is not None and prev_close > 0:
        price = prev_close
        chg_pct = 0.0
    elif prev_close is not None and prev_close > 0:
        chg_pct = round(((price - prev_close) / prev_close) * 100.0, 2)
    else:
        chg_pct = 0.0

    vol_int = int(round(volume)) if volume is not None and volume >= 0 else None
    rvol = round(vol_int / avg_vol_20d, 2) if (vol_int is not None and avg_vol_20d and avg_vol_20d > 0) else None
    dollar_vol = int(round(price * vol_int)) if vol_int is not None else None

    return {
        "price": _round_px(price),
        "prev_close": _round_px(prev_close),
        "chg_pct": chg_pct,
        "open": _round_px(open_px),
        "high": _round_px(high_px),
        "low": _round_px(low_px),
        "volume": vol_int,
        "avg_vol_20d": avg_vol_20d,
        "rvol": rvol,
        "dollar_vol": dollar_vol,
        "split_pending": split_pending,
        "ts": int(ts_val) if ts_val is not None else None,
    }


def build_live_quotes_payload(
    tickers: list[str],
    max_workers: int = 12,
    timeout: float = 8.0,
) -> dict[str, Any]:
    """Fetch live quotes across `tickers` in parallel and assemble the output snapshot."""
    now_utc = _utcnow()
    now_ny = now_utc.astimezone(NY_TZ)
    session_code, session_label, _ = get_market_session(now_ny)
    trade_date = get_trading_session_date(now_ny)
    market_open = session_code not in ("MARKET_BREAK", "WEEKEND")

    quotes: dict[str, dict[str, Any]] = {}
    if tickers:
        workers = max(1, min(max_workers, len(tickers)))
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
            future_map = {
                executor.submit(fetch_ticker_quote, tk, session_code, trade_date, timeout): tk
                for tk in tickers
            }
            for fut in concurrent.futures.as_completed(future_map):
                tk = future_map[fut]
                try:
                    q = fut.result()
                    if q is not None:
                        quotes[tk] = q
                except Exception:
                    continue

    ordered_quotes = {tk: quotes[tk] for tk in tickers if tk in quotes}
    return {
        "schema_version": 1,
        "updated_utc": now_utc.isoformat(),
        "asof_et": now_ny.strftime("%Y-%m-%d %H:%M:%S %Z"),
        "session": session_code,
        "session_label": session_label,
        "market_open": market_open,
        "trade_date": trade_date.isoformat(),
        "universe_count": len(tickers),
        "quotes": ordered_quotes,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch live ETF quotes from Yahoo Finance v8 chart API.")
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG_PATH, help="Path to catalog.json")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT_PATH, help="Output JSON path")
    parser.add_argument("--max-workers", type=int, default=12, help="Parallel worker threads (default: 12)")
    parser.add_argument("--timeout", type=float, default=8.0, help="HTTP timeout per request in seconds (default: 8)")
    parser.add_argument("--limit", type=int, default=0, help="Optional max ticker count (0 = all)")
    args = parser.parse_args()

    t0 = time.monotonic()
    tickers = load_catalog_tickers(args.catalog)
    if args.limit > 0:
        tickers = tickers[: args.limit]

    payload = build_live_quotes_payload(tickers, max_workers=args.max_workers, timeout=args.timeout)
    _atomic_write_json(args.output, payload, separators=(",", ":"))
    elapsed = time.monotonic() - t0
    size_bytes = args.output.stat().st_size if args.output.is_file() else 0
    print(
        f"[Live Quotes] {len(payload['quotes'])}/{len(tickers)} tickers fetched in {elapsed:.2f}s "
        f"[{payload['session']}] -> {args.output} ({size_bytes:,} bytes)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
