"""CUSIP -> ticker / security type via OpenFIGI (no key: 25 requests/min x 10 jobs), cached on disk.

The cache is committed (data/13f/cusip_map.json) so each CUSIP is looked up once, ever.
CINS codes (foreign issuers, first character a letter) are tried as ID_CINS when ID_CUSIP misses.
"""
from __future__ import annotations

import json
import os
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
    todo = sorted({c for c in cusips if c and c not in cache})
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
