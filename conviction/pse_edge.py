"""
PSE Edge — daily price history for Philippine Stock Exchange listings.

Yahoo Finance does not carry the PSE ('*.PS' symbols return "Quote not
found"), so Philippine names used to fall back to thinly traded US OTC lines
in USD, some of which barely trade. PSE Edge (edge.pse.com.ph) is the
exchange's own disclosure site; the same endpoints its company pages use
serve the full daily history:

  GET  /autoComplete/searchCompanyNameSymbol.ax?term=MER  -> [{"cmpyId": "118", "symbol": "MER", ...}]
  GET  /companyPage/stockData.do?cmpy_id=118             -> HTML with <option value="137" ...>MER</option>
  POST /common/DisclosureCht.ax  {cmpy_id, security_id, startDate, endDate (MM-DD-YYYY)}
                                                         -> {"chartData": [{"CLOSE": 419.0, "CHART_DATE": "Dec 01, 2026 00:00:00", ...}]}

Closes are as traded (not dividend-adjusted). Every public function returns
None on failure instead of raising, so a PSE Edge outage never breaks a build.
"""
from __future__ import annotations

import math
import re
import time
from datetime import date, datetime, timedelta

BASE_URL = "https://edge.pse.com.ph"
TIMEOUT_S = 20
RETRIES = 3
CALL_DELAY_S = 0.4
HEADERS = {
    # Generic client name only — no personal or project details.
    "User-Agent": "Mozilla/5.0 (compatible; market-data-fetcher/1.0)",
    "Accept": "application/json, text/html;q=0.9, */*;q=0.8",
}
_CHART_DATE_FMT = "%b %d, %Y %H:%M:%S"


def _request(method: str, path: str, **kw):
    """requests call with timeout + bounded retry/backoff; None when every attempt fails."""
    import requests

    for attempt in range(RETRIES):
        try:
            resp = requests.request(method, BASE_URL + path, headers=HEADERS, timeout=TIMEOUT_S, **kw)
            if resp.status_code == 200:
                time.sleep(CALL_DELAY_S)
                return resp
            print(f"    PSE Edge {path} → HTTP {resp.status_code} (attempt {attempt + 1}/{RETRIES})")
        except Exception as e:  # noqa: BLE001 — network errors of every kind
            print(f"    PSE Edge {path} failed ({str(e)[:80]}) (attempt {attempt + 1}/{RETRIES})")
        if attempt < RETRIES - 1:
            time.sleep(2.0 * (2 ** attempt))
    return None


def parse_security_id(html: str, symbol: str) -> str | None:
    """security_id for `symbol` from the stockData page's <select name="security_id">."""
    options = re.findall(r'<option\s+value="(\d+)"([^>]*)>\s*([^<\s]+)\s*</option>', html or "")
    for value, _attrs, label in options:
        if label.upper() == symbol.upper():
            return value
    for value, attrs, _label in options:
        if "selected" in attrs:
            return value
    return None


def parse_chart_data(rows) -> list[list] | None:
    """[[YYYY-MM-DD, close], ...] from a DisclosureCht chartData list: sorted,
    one row per date (last wins), finite positive closes only."""
    by_date: dict[str, float] = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        try:
            d = datetime.strptime(str(row.get("CHART_DATE", "")).strip(), _CHART_DATE_FMT).date()
            close = float(row.get("CLOSE"))
        except (TypeError, ValueError):
            continue
        if math.isnan(close) or math.isinf(close) or close <= 0:
            continue
        by_date[d.isoformat()] = close
    out = [[d, round(v, 4)] for d, v in sorted(by_date.items())]
    return out or None


def resolve_ids(symbol: str) -> tuple[str, str] | None:
    """(cmpy_id, security_id) for a PSE symbol such as 'MER', or None."""
    resp = _request("GET", "/autoComplete/searchCompanyNameSymbol.ax", params={"term": symbol})
    if resp is None:
        return None
    try:
        matches = [m for m in resp.json() if str(m.get("symbol", "")).upper() == symbol.upper()]
    except Exception:  # noqa: BLE001 — non-JSON body
        return None
    if not matches:
        print(f"    PSE Edge: no listing named {symbol}")
        return None
    cmpy_id = str(matches[0].get("cmpyId") or "")
    if not cmpy_id:
        return None
    page = _request("GET", "/companyPage/stockData.do", params={"cmpy_id": cmpy_id})
    security_id = parse_security_id(page.text, symbol) if page is not None else None
    return (cmpy_id, security_id) if security_id else None


def fetch_history(symbol: str, years: int = 2, today: date | None = None) -> list[list] | None:
    """Daily closes for a PSE symbol ('MER' or 'MER.PS') over the last `years` years."""
    base = symbol[:-3] if symbol.upper().endswith(".PS") else symbol
    ids = resolve_ids(base)
    if not ids:
        return None
    cmpy_id, security_id = ids
    end = today or date.today()
    start = end - timedelta(days=365 * years + 1)
    resp = _request("POST", "/common/DisclosureCht.ax", json={
        "cmpy_id": cmpy_id,
        "security_id": security_id,
        "startDate": start.strftime("%m-%d-%Y"),
        "endDate": end.strftime("%m-%d-%Y"),
    })
    if resp is None:
        return None
    try:
        return parse_chart_data(resp.json().get("chartData"))
    except Exception:  # noqa: BLE001 — non-JSON body
        return None
