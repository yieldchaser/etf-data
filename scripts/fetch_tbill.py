"""Monthly 3-month US Treasury bill rate (FRED TB3MS) for the Portfolio Lab risk-free rate.

    python scripts/fetch_tbill.py --out docs/data/tbill_monthly.json

Writes {"source": ..., "rates": {"YYYY-MM": annual_rate_decimal}}. FRED's public CSV endpoint
needs no API key. On any failure the existing file is left untouched (exit code 0), so the site
keeps the last good copy.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import time
from pathlib import Path

import requests

URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=TB3MS"


def parse(text: str) -> dict[str, float]:
    rates = {}
    for row in csv.DictReader(io.StringIO(text)):
        d, v = row.get("observation_date") or row.get("DATE"), row.get("TB3MS")
        try:
            rates[d[:7]] = round(float(v) / 100, 5)
        except (TypeError, ValueError):
            continue
    return rates


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="docs/data/tbill_monthly.json")
    a = ap.parse_args()
    rates, err = {}, None
    for attempt in range(4):
        try:
            r = requests.get(URL, timeout=60)
            r.raise_for_status()
            rates = parse(r.text)
            break
        except Exception as exc:  # noqa: BLE001
            err = exc
            time.sleep(5 * (attempt + 1))
    if not rates:
        print(f"T-bill fetch skipped: {err}", file=sys.stderr)
        return 0
    if len(rates) < 100:
        print(f"T-bill fetch returned only {len(rates)} months; keeping the existing file", file=sys.stderr)
        return 0
    Path(a.out).write_text(json.dumps({"source": "FRED TB3MS (3-month T-bill, secondary market, monthly avg)",
                                       "rates": rates}, separators=(",", ":")), encoding="utf-8")
    print(f"T-bill rates: {len(rates)} months, latest {max(rates)} = {rates[max(rates)]:.4f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
