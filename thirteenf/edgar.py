"""Polite SEC EDGAR client.

SEC fair-access rules: declare a contact in the User-Agent ("Name email") and stay
under 10 requests/second. The contact comes only from the SEC_USER_AGENT
environment variable (a GitHub Actions secret), never from code.
"""
from __future__ import annotations

import os
import threading
import time
from pathlib import Path

import requests

SEC_RATE = 8.0                      # requests per second, below the 10/s limit
_lock = threading.Lock()
_last = [0.0]


class EdgarConfigError(RuntimeError):
    pass


def user_agent() -> str:
    ua = os.environ.get("SEC_USER_AGENT", "").strip()
    if "@" not in ua:
        raise EdgarConfigError(
            "SEC_USER_AGENT is not set (expected 'Name contact-email'). "
            "Add it as a repository secret; SEC refuses automated requests without a contact."
        )
    return ua


_session: requests.Session | None = None


def session() -> requests.Session:
    global _session
    if _session is None:
        s = requests.Session()
        s.headers.update({"User-Agent": user_agent(), "Accept-Encoding": "gzip, deflate"})
        _session = s
    return _session


def _throttle() -> None:
    with _lock:
        wait = _last[0] + 1.0 / SEC_RATE - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        _last[0] = time.monotonic()


def get(url: str, *, retries: int = 5, timeout: int = 60, stream: bool = False) -> requests.Response:
    """GET with throttling and backoff on 429 / 5xx / rate-limit pages."""
    last_exc: Exception | None = None
    for attempt in range(retries):
        _throttle()
        try:
            r = session().get(url, timeout=timeout, stream=stream)
        except requests.RequestException as exc:          # network hiccup
            last_exc = exc
            time.sleep(2 ** attempt)
            continue
        if r.status_code == 404:
            return r
        throttled = r.status_code in (403, 429, 503) or (
            not stream and "Request Rate Threshold Exceeded" in r.text[:2000])
        if throttled or r.status_code >= 500:
            time.sleep(min(60, 5 * 2 ** attempt))
            continue
        return r
    if last_exc:
        raise last_exc
    raise RuntimeError(f"EDGAR kept refusing {url}")


def get_json(url: str) -> dict | None:
    r = get(url)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json()


def download(url: str, dest: Path) -> Path:
    """Stream a large file (bulk data sets) to disk; skip when already present."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 1_000_000:
        return dest
    r = get(url, stream=True, timeout=300)
    r.raise_for_status()
    tmp = dest.with_suffix(dest.suffix + ".part")
    with open(tmp, "wb") as f:
        for chunk in r.iter_content(1 << 20):
            f.write(chunk)
    with open(tmp, "rb") as f:
        if f.read(2) != b"PK":
            tmp.unlink(missing_ok=True)
            raise RuntimeError(f"{url} did not return a zip (blocked or moved)")
    tmp.replace(dest)
    return dest


def submissions(cik: int | str) -> dict | None:
    """Filer submissions JSON, including the paged older-filings files."""
    cik10 = f"{int(cik):010d}"
    base = get_json(f"https://data.sec.gov/submissions/CIK{cik10}.json")
    if not base:
        return None
    recent = base.get("filings", {}).get("recent", {})
    for extra in base.get("filings", {}).get("files", []) or []:
        page = get_json(f"https://data.sec.gov/submissions/{extra['name']}")
        if not page:
            continue
        for k, v in page.items():
            if isinstance(v, list) and k in recent:
                recent[k] = recent[k] + v
    return base


def filing_rows(sub: dict, forms: tuple[str, ...]) -> list[dict]:
    """Flatten a submissions payload to filing dicts for the given form types."""
    r = sub.get("filings", {}).get("recent", {})
    keys = ("accessionNumber", "filingDate", "reportDate", "form", "primaryDocument")
    out = []
    for i, form in enumerate(r.get("form", [])):
        if form in forms:
            out.append({k: (r.get(k) or [None] * (i + 1))[i] for k in keys})
    return out


def archive_url(cik: int | str, accession: str, name: str = "") -> str:
    acc = accession.replace("-", "")
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc}/{name}"
