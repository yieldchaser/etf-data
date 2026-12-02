"""CUSIP -> ticker / security type via OpenFIGI (no key: 25 requests/min x 10 jobs), cached on disk.

The cache is committed (data/13f/cusip_map.json) so each CUSIP is looked up once, ever.
CINS codes (foreign issuers, first character a letter) are tried as ID_CINS when ID_CUSIP misses.
"""
from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path

import requests

OPENFIGI = "https://api.openfigi.com/v3/mapping"
BATCH = 10                          # jobs per request without an API key
PAUSE = 2.6                         # seconds between requests (~23/min, under the 25/min limit)
ETF_TYPES = {"ETP", "ETF", "Closed-End Fund", "Mutual Fund", "Unit Trust", "Open-End Fund"}


def load(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save(path: Path, cache: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(cache, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    tmp.replace(path)


def _pick(data: list[dict]) -> dict | None:
    if not data:
        return None
    us = [d for d in data if d.get("exchCode") == "US"] or data
    d = us[0]
    return {"ticker": (d.get("ticker") or "").replace("/", "."), "name": d.get("name") or "",
            "type": d.get("securityType2") or d.get("securityType") or "", "exch": d.get("exchCode") or "",
            "figi": d.get("compositeFIGI") or d.get("figi") or ""}


def _post(jobs: list[dict], session: requests.Session) -> list:
    for attempt in range(6):
        r = session.post(OPENFIGI, json=jobs, timeout=60)
        if r.status_code == 429:
            time.sleep(15 * (attempt + 1))
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError("OpenFIGI kept rate-limiting")


def map_cusips(cusips: list[str], cache_path: Path, budget_s: float | None = None) -> dict:
    """Resolve unseen CUSIPs into the cache. Misses are cached as {} so they are not retried every run."""
    cache = load(cache_path)
    todo = [c for c in dict.fromkeys(cusips) if c and c not in cache]     # keep the caller's priority order
    s = requests.Session()
    s.headers["Content-Type"] = "application/json"
    if os.environ.get("OPENFIGI_API_KEY"):
        s.headers["X-OPENFIGI-APIKEY"] = os.environ["OPENFIGI_API_KEY"]
    t0 = time.monotonic()
    for i in range(0, len(todo), BATCH):
        if budget_s and time.monotonic() - t0 > budget_s:
            break
        chunk = todo[i:i + BATCH]
        res = _post([{"idType": "ID_CUSIP", "idValue": c, "exchCode": "US"} for c in chunk], s)
        retry = []
        for c, r in zip(chunk, res):
            hit = _pick(r.get("data") or [])
            if hit:
                cache[c] = hit
            else:
                retry.append(c)
        if retry:
            time.sleep(PAUSE)
            res2 = _post([{"idType": "ID_CINS" if c[0].isalpha() else "ID_CUSIP", "idValue": c} for c in retry], s)
            for c, r in zip(retry, res2):
                cache[c] = _pick(r.get("data") or []) or {}
        if i // BATCH % 20 == 0:
            save(cache_path, cache)
        time.sleep(PAUSE)
    save(cache_path, cache)
    return cache


def is_fund(info: dict | None) -> bool:
    return bool(info) and info.get("type", "") in ETF_TYPES


def security_keys(cusips: list[str], cache: dict) -> dict[str, str]:
    """Merge share classes of one issuer (GOOG / GOOGL) under one key.

    Common stock of the same issuer shares the first 6 CUSIP characters; funds (ETFs from one
    trust share that prefix too) and unmapped securities keep their full CUSIP as key.
    """
    keys = {}
    for c in cusips:
        info = cache.get(c) or {}
        typ = info.get("type", "")
        equity = bool(info) and not is_fund(info) and ("Common" in typ or typ in ("ADR", "REIT", "Ordinary Shares"))
        keys[c] = c[:6] if equity else c
    return keys


# ── exact name fallback (no rate limit) ──────────────────────────────────────
_SUFFIX = re.compile(r"\b(INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LTD|LIMITED|PLC|LLC|LP|L P|SA|S A|NV|N V|AG|SE|HOLDINGS?|"
                     r"GROUP|THE|NEW|DEL|DE|MD|COM|CL [A-Z]|CLASS [A-Z]|ORD|SHS|ADR|SPONSORED|SPON)\b")


def norm_name(n: str) -> str:
    n = re.sub(r"/[A-Z]{2,3}/?", " ", str(n or "").upper())          # /DE/, /MD/ state tags
    n = re.sub(r"[^A-Z0-9 ]", " ", n.replace("&", " AND "))
    n = _SUFFIX.sub(" ", n)
    return " ".join(n.split())


def name_fallback(cache: dict, issuers: dict[str, str], sec_tickers: list[list]) -> int:
    """Fill CUSIPs OpenFIGI has not mapped (missing or cached miss) by an EXACT normalised-name match
    against SEC's company ticker list. Names shared by several companies are skipped, never guessed.
    `sec_tickers` rows: [cik, name, ticker, exchange]. Returns how many were filled."""
    by_name: dict[str, set] = {}
    tick_ex: dict[str, str] = {}
    for _cik, name, ticker, exch in sec_tickers:
        if not ticker:
            continue
        by_name.setdefault(norm_name(name), set()).add(_cik)
        tick_ex.setdefault(f"{_cik}", ticker)            # first listed ticker = primary class
    filled = 0
    for cusip, issuer in issuers.items():
        if cache.get(cusip):
            continue
        ciks = by_name.get(norm_name(issuer))
        if not ciks or len(ciks) != 1:
            continue
        t = tick_ex.get(f"{next(iter(ciks))}")
        if t:
            cache[cusip] = {"ticker": t.replace("-", "."), "name": issuer, "type": "Common Stock", "exch": "US", "figi": "", "src": "name"}
            filled += 1
    return filled


# ── exact CUSIP -> symbol from SEC fails-to-deliver data (official, no rate limit) ──
FTD_PAGE = "https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data"


def ftd_stamp(url: str) -> str:
    """'202609a' from '.../cnsfails202609a.zip': file order is by date, not by URL (paths differ by era)."""
    m = re.search(r"cnsfails(\d{6}[ab])", url)
    return m.group(1) if m else ""


def ftd_symbols(files: int = 96) -> dict[str, tuple[str, str]]:
    """{cusip: (symbol, description)} from the last `files` half-month SEC fails-to-deliver files.
    Newer files win, so a CUSIP whose ticker changed gets its latest symbol."""
    import io
    import zipfile
    from . import edgar
    html = edgar.get(FTD_PAGE).text
    links = sorted(set(re.findall(r'href="([^"]*cnsfails\d{6}[ab]\.zip)"', html)), key=ftd_stamp)   # oldest -> newest
    out: dict[str, tuple[str, str]] = {}
    for u in links[-files:]:
        full = u if u.startswith("http") else "https://www.sec.gov" + u
        r = edgar.get(full)
        if r.status_code != 200 or r.content[:2] != b"PK":
            continue
        with zipfile.ZipFile(io.BytesIO(r.content)) as z:
            for name in z.namelist():
                for line in z.read(name).decode("latin-1").splitlines()[1:]:
                    parts = line.split("|")
                    if len(parts) >= 5 and len(parts[1].strip()) == 9 and parts[2].strip():
                        out[parts[1].strip().upper()] = (parts[2].strip().upper(), parts[4].strip())
    return out


def ftd_fill(cache: dict, cusips: list[str], ftd: dict[str, tuple[str, str]]) -> int:
    """Fill unmapped CUSIPs with their exact SEC symbol. Funds/ETFs are recognised by description."""
    filled = 0
    for c in cusips:
        if c not in ftd:
            continue
        sym, desc = ftd[c]
        if cache.get(c):                                   # mapped already: the official SEC symbol wins
            if cache[c].get("ticker") != sym.replace("/", "."):
                cache[c]["ticker"] = sym.replace("/", ".")
                filled += 1
            continue
        is_fund = bool(re.search(r"\bETF\b|\bFUND\b|\bTRUST\b.*\bSHS\b|ISHARES|SPDR|INVESCO QQQ|PROSHARES|DIREXION|VANGUARD", desc.upper()))
        cache[c] = {"ticker": sym.replace("/", "."), "name": desc.title(), "type": "ETP" if is_fund else "Common Stock",
                    "exch": "US", "figi": "", "src": "ftd"}
        filled += 1
    return filled
