"""
Markets History — monthly close data for broad market indices, metals, and energy.

Fetches end-of-period monthly data from FRED (primary) and yfinance (fallback
for international indices without FRED series). Writes the consolidated output
to docs/data/market_returns.json for the Conviction Labs dashboard.

Usage:
    python -m conviction.markets_history
    python -m conviction.markets_history --full-refresh
    python -m conviction.markets_history --assets sp500,gold --dry-run
    python -m conviction.markets_history --validate-only
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

# ─── Platform encoding fix (Windows CI) ──────────────────────────────────────
if sys.platform.startswith("win"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except AttributeError:
        pass


# ─── Safe JSON encoder (NaN → null) ─────────────────────────────────────────

class _SafeEncoder(json.JSONEncoder):
    """Encode NaN / ±Inf floats as JSON null instead of invalid bare NaN."""

    def iterencode(self, o, _one_shot=False):
        return super().iterencode(self._sanitise(o), _one_shot)

    def _sanitise(self, obj):
        if isinstance(obj, float):
            return None if (math.isnan(obj) or math.isinf(obj)) else obj
        if isinstance(obj, dict):
            return {k: self._sanitise(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [self._sanitise(v) for v in obj]
        return obj


def _write_json_atomic(path: Path, text: str) -> None:
    """Write JSON atomically: write to .tmp then os.replace to avoid truncated files."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _dumps(obj: Any, **kwargs) -> str:
    """json.dumps using _SafeEncoder (NaN → null)."""
    kwargs.setdefault("cls", _SafeEncoder)
    return json.dumps(obj, **kwargs)


# ─── Asset Registry ──────────────────────────────────────────────────────────

ASSET_REGISTRY: list[dict[str, str]] = [
    # Equities
    {
        "key": "sp500", "name": "S&P 500", "category": "equity",
        "native_ccy": "USD", "source_type": "yfinance", "series_id": "^GSPC",
        "return_type": "price", "notes": "yfinance — longer history than FRED SP500",
    },
    {
        "key": "nasdaq", "name": "NASDAQ Composite", "category": "equity",
        "native_ccy": "USD", "source_type": "fred", "series_id": "NASDAQCOM",
        "return_type": "price", "notes": "",
    },
    {
        "key": "nasdaq100", "name": "NASDAQ-100", "category": "equity",
        "native_ccy": "USD", "source_type": "yfinance", "series_id": "^NDX",
        "return_type": "price", "notes": "no FRED series",
    },
    {
        "key": "djia", "name": "Dow Jones Industrial Average", "category": "equity",
        "native_ccy": "USD", "source_type": "yfinance", "series_id": "^DJI",
        "return_type": "price", "notes": "yfinance — longer history than FRED DJIA",
    },
    {
        "key": "wilshire5000", "name": "Wilshire 5000 Total Market", "category": "equity",
        "native_ccy": "USD", "source_type": "fred", "series_id": "WILL5000IND",
        "return_type": "price", "notes": "",
    },
    {
        "key": "dax", "name": "DAX (Germany)", "category": "equity",
        "native_ccy": "EUR", "source_type": "yfinance", "series_id": "^GDAXI",
        "return_type": "price", "notes": "no FRED",
    },
    {
        "key": "nikkei", "name": "Nikkei 225 (Japan)", "category": "equity",
        "native_ccy": "JPY", "source_type": "yfinance", "series_id": "^N225",
        "return_type": "price", "notes": "no FRED",
    },
    {
        "key": "sensex", "name": "BSE Sensex (India)", "category": "equity",
        "native_ccy": "INR", "source_type": "yfinance", "series_id": "^BSESN",
        "return_type": "price", "notes": "no FRED",
    },
    # International Equities
    {
        "key": "asx200", "name": "ASX 200 (Australia)", "category": "equity",
        "native_ccy": "AUD", "source_type": "yfinance", "series_id": "^AXJO",
        "return_type": "price", "notes": "yfinance",
    },
    {
        "key": "ftse100", "name": "FTSE 100 (UK)", "category": "equity",
        "native_ccy": "GBP", "source_type": "yfinance", "series_id": "^FTSE",
        "return_type": "price", "notes": "yfinance",
    },
    {
        "key": "hang_seng", "name": "Hang Seng Index (Hong Kong)", "category": "equity",
        "native_ccy": "HKD", "source_type": "yfinance", "series_id": "^HSI",
        "return_type": "price", "notes": "yfinance",
    },
    {
        "key": "bovespa", "name": "Bovespa (Brazil)", "category": "equity",
        "native_ccy": "BRL", "source_type": "yfinance", "series_id": "^BVSP",
        "return_type": "price", "notes": "yfinance",
    },
    {
        "key": "shanghai", "name": "Shanghai Composite (China)", "category": "equity",
        "native_ccy": "CNY", "source_type": "yfinance", "series_id": "000001.SS",
        "return_type": "price", "notes": "yfinance",
    },
    {
        "key": "msci_em", "name": "MSCI Emerging Markets", "category": "equity",
        "native_ccy": "USD", "source_type": "yfinance", "series_id": "EEM",
        "return_type": "price", "notes": "yfinance ETF proxy",
    },
    # Precious Metals — use yfinance futures for longer history (FRED series are limited/discontinued)
    {
        "key": "gold", "name": "Gold (USD/oz)", "category": "precious_metals",
        "native_ccy": "USD", "source_type": "yfinance", "series_id": "GC=F",
        "return_type": "price", "notes": "Gold futures, 1979+",
    },
    {
        "key": "silver", "name": "Silver (USD/oz)", "category": "precious_metals",
        "native_ccy": "USD", "source_type": "yfinance", "series_id": "SI=F",
        "return_type": "price", "notes": "Silver futures, 1979+",
    },
    {
        "key": "platinum", "name": "Platinum (USD/oz)", "category": "precious_metals",
        "native_ccy": "USD", "source_type": "yfinance", "series_id": "PL=F",
        "return_type": "price", "notes": "Platinum futures, 1986+",
    },
    {
        "key": "palladium", "name": "Palladium (USD/oz)", "category": "precious_metals",
        "native_ccy": "USD", "source_type": "yfinance", "series_id": "PA=F",
        "return_type": "price", "notes": "Palladium futures, 2000+",
    },
    # Energy
    {
        "key": "wti_crude", "name": "WTI Crude Oil (USD/bbl)", "category": "energy",
        "native_ccy": "USD", "source_type": "fred", "series_id": "DCOILWTICO", "fallback_series_id": "CL=F",
        "return_type": "price", "notes": "daily → EOP monthly",
    },
    {
        "key": "brent_crude", "name": "Brent Crude Oil (USD/bbl)", "category": "energy",
        "native_ccy": "USD", "source_type": "fred", "series_id": "DCOILBRENTEU", "fallback_series_id": "BZ=F",
        "return_type": "price", "notes": "daily → EOP monthly",
    },
    {
        "key": "natural_gas", "name": "Natural Gas (USD/MMBtu)", "category": "energy",
        "native_ccy": "USD", "source_type": "fred", "series_id": "MHHNGSP", "fallback_series_id": "NG=F",
        "return_type": "price", "notes": "",
    },
    {
        "key": "coal", "name": "Coal (Aus Thermal, USD/t)", "category": "energy",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PCOALAUUSDM",
        "return_type": "price", "notes": "IMF monthly",
    },
    # Base Metals
    {
        "key": "copper", "name": "Copper (USD/lb)", "category": "base_metals",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PCOPPUSDM", "fallback_series_id": "HG=F",
        "return_type": "price", "notes": "IMF/World Bank monthly", "scale": 0.00045359237, "fallback_scale": 0.01,
    },
    {
        "key": "aluminum", "name": "Aluminum (USD/mt)", "category": "base_metals",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PALUMUSDM",
        "return_type": "price", "notes": "IMF/World Bank monthly",
    },
    {
        "key": "nickel", "name": "Nickel (USD/mt)", "category": "base_metals",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PNICKUSDM",
        "return_type": "price", "notes": "IMF/World Bank monthly",
    },
    {
        "key": "zinc", "name": "Zinc (USD/mt)", "category": "base_metals",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PZINCUSDM",
        "return_type": "price", "notes": "IMF/World Bank monthly",
    },
    {
        "key": "iron_ore", "name": "Iron Ore (USD/dmt)", "category": "base_metals",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PIORECRUSDM",
        "return_type": "price", "notes": "IMF/World Bank monthly",
    },
    {
        "key": "tin", "name": "Tin (USD/mt)", "category": "base_metals",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PTINUSDM",
        "return_type": "price", "notes": "IMF/World Bank monthly",
    },
    {
        "key": "lead", "name": "Lead (USD/mt)", "category": "base_metals",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PLEADUSDM",
        "return_type": "price", "notes": "IMF/World Bank monthly",
    },
    # Agriculture
    {
        "key": "wheat", "name": "Wheat (USD/mt)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PWHEAMTUSDM", "fallback_series_id": "ZW=F",
        "return_type": "price", "notes": "IMF/World Bank monthly", "scale": 1.0, "fallback_scale": 0.367437,
    },
    {
        "key": "corn", "name": "Corn / Maize (USD/mt)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PMAIZMTUSDM", "fallback_series_id": "ZC=F",
        "return_type": "price", "notes": "IMF/World Bank monthly", "scale": 1.0, "fallback_scale": 0.393683,
    },
    {
        "key": "soybeans", "name": "Soybeans (USD/mt)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PSOYBUSDM", "fallback_series_id": "ZS=F",
        "return_type": "price", "notes": "IMF/World Bank monthly", "scale": 1.0, "fallback_scale": 0.367437,
    },
    {
        "key": "cotton", "name": "Cotton (USD/kg)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PCOTTINDUSDM", "fallback_series_id": "CT=F",
        "return_type": "price", "notes": "IMF/World Bank monthly", "scale": 0.0220462262, "fallback_scale": 0.022046226,
    },
    {
        "key": "sugar", "name": "Sugar (USD/kg)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PSUGAISAUSDM", "fallback_series_id": "SB=F",
        "return_type": "price", "notes": "ISA price, IMF monthly", "scale": 0.0220462262, "fallback_scale": 0.022046226,
    },
    {
        "key": "coffee", "name": "Coffee Arabica (USD/kg)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PCOFFOTMUSDM", "fallback_series_id": "KC=F",
        "return_type": "price", "notes": "IMF/World Bank monthly", "scale": 0.0220462262, "fallback_scale": 0.022046226,
    },
    {
        "key": "cocoa", "name": "Cocoa (USD/kg)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PCOCOUSDM", "fallback_series_id": "CC=F",
        "return_type": "price", "notes": "IMF/World Bank monthly", "scale": 0.001, "fallback_scale": 1.0,
    },
    {
        "key": "rice", "name": "Rice (USD/mt)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PRICENPQUSDM", "fallback_series_id": "ZR=F",
        "return_type": "price", "notes": "IMF 5% broken, USD/MT", "scale": 1.0, "fallback_scale": 22.046226,
    },
    {
        "key": "palm_oil", "name": "Palm Oil (USD/mt)", "category": "agriculture",
        "native_ccy": "USD", "source_type": "fred", "series_id": "PPOILUSDM",
        "return_type": "price", "notes": "IMF/World Bank monthly",
    },
    # FX Rates (stored as USD per 1 unit of foreign currency — inverted where needed)
    {
        "key": "fx_usdinr", "name": "USD/INR", "category": "fx",
        "native_ccy": "INR", "source_type": "fred", "series_id": "DEXINUS", "fallback_series_id": "USDINR=X",
        "return_type": "fx", "notes": "FRED: INR per USD → inverted to USD per INR",
        "invert": True,
    },
    {
        "key": "fx_usdjpy", "name": "USD/JPY", "category": "fx",
        "native_ccy": "JPY", "source_type": "fred", "series_id": "DEXJPUS", "fallback_series_id": "JPY=X",
        "return_type": "fx", "notes": "FRED: JPY per USD → inverted",
        "invert": True,
    },
    {
        "key": "fx_eurusd", "name": "EUR/USD", "category": "fx",
        "native_ccy": "EUR", "source_type": "fred", "series_id": "DEXUSEU", "fallback_series_id": "EURUSD=X",
        "return_type": "fx", "notes": "FRED: USD per EUR — no inversion",
        "invert": False,
    },
    {
        "key": "fx_gbpusd", "name": "GBP/USD", "category": "fx",
        "native_ccy": "GBP", "source_type": "fred", "series_id": "DEXUSUK", "fallback_series_id": "GBPUSD=X",
        "return_type": "fx", "notes": "FRED: USD per GBP — no inversion",
        "invert": False,
    },
    {
        "key": "fx_usdcny", "name": "USD/CNY", "category": "fx",
        "native_ccy": "CNY", "source_type": "fred", "series_id": "DEXCHUS", "fallback_series_id": "CNY=X",
        "return_type": "fx", "notes": "FRED: CNY per USD → inverted",
        "invert": True,
    },
    {
        "key": "fx_usdcad", "name": "USD/CAD", "category": "fx",
        "native_ccy": "CAD", "source_type": "fred", "series_id": "DEXCAUS", "fallback_series_id": "CAD=X",
        "return_type": "fx", "notes": "FRED: CAD per USD → inverted",
        "invert": True,
    },
    {
        "key": "fx_usdaud", "name": "USD/AUD", "category": "fx",
        "native_ccy": "AUD", "source_type": "fred", "series_id": "DEXUSAL", "fallback_series_id": "AUDUSD=X",
        "return_type": "fx", "notes": "FRED: AUD per USD → inverted",
        "invert": True,
    },
    {
        "key": "fx_usdsgd", "name": "USD/SGD", "category": "fx",
        "native_ccy": "SGD", "source_type": "fred", "series_id": "DEXSIUS", "fallback_series_id": "USDSGD=X",
        "return_type": "fx", "notes": "FRED: SGD per USD → inverted",
        "invert": True,
    },
    {
        "key": "fx_usdbrl", "name": "USD/BRL", "category": "fx",
        "native_ccy": "BRL", "source_type": "fred", "series_id": "DEXBZUS", "fallback_series_id": "USDBRL=X",
        "return_type": "fx", "notes": "FRED: BRL per USD → inverted",
        "invert": True,
    },
    {
        "key": "fx_usdmxn", "name": "USD/MXN", "category": "fx",
        "native_ccy": "MXN", "source_type": "fred", "series_id": "DEXMXUS", "fallback_series_id": "USDMXN=X",
        "return_type": "fx", "notes": "FRED: MXN per USD → inverted",
        "invert": True,
    },
    {
        "key": "fx_usdkrw", "name": "USD/KRW", "category": "fx",
        "native_ccy": "KRW", "source_type": "fred", "series_id": "DEXKOUS", "fallback_series_id": "KRW=X",
        "return_type": "fx", "notes": "FRED: KRW per USD → inverted",
        "invert": True,
    },
    {
        "key": "fx_usdchf", "name": "USD/CHF", "category": "fx",
        "native_ccy": "CHF", "source_type": "fred", "series_id": "DEXSZUS", "fallback_series_id": "USDCHF=X",
        "return_type": "fx", "notes": "FRED: CHF per USD → inverted",
        "invert": True,
    },
    # Real Estate
    {
        "key": "us_home_prices", "name": "US Home Prices (Case-Shiller)", "category": "real_estate",
        "native_ccy": "USD", "source_type": "fred", "series_id": "CSUSHPISA",
        "return_type": "price", "notes": "National, monthly, 1987+",
    },
]

# Interest rate series — stored as yield levels (not returns), used in View H
RATES_REGISTRY: list[dict[str, str]] = [
    {
        "key": "us_3m_tbill", "name": "US 3M T-Bill", "category": "rates",
        "native_ccy": "USD", "source_type": "fred", "series_id": "TB3MS",
        "return_type": "yield", "notes": "1934+",
    },
    {
        "key": "us_2y", "name": "US 2Y Treasury", "category": "rates",
        "native_ccy": "USD", "source_type": "fred", "series_id": "GS2",
        "return_type": "yield", "notes": "1976+",
    },
    {
        "key": "us_10y", "name": "US 10Y Treasury", "category": "rates",
        "native_ccy": "USD", "source_type": "fred", "series_id": "GS10",
        "return_type": "yield", "notes": "1953+",
    },
    {
        "key": "us_30y", "name": "US 30Y Treasury", "category": "rates",
        "native_ccy": "USD", "source_type": "fred", "series_id": "GS30",
        "return_type": "yield", "notes": "1977+",
    },
    {
        "key": "fed_funds", "name": "Fed Funds Rate", "category": "rates",
        "native_ccy": "USD", "source_type": "fred", "series_id": "FEDFUNDS",
        "return_type": "yield", "notes": "1954+",
    },
    {
        "key": "moodys_baa", "name": "Moody's BAA Corp", "category": "rates",
        "native_ccy": "USD", "source_type": "fred", "series_id": "DBAA",
        "return_type": "yield", "notes": "1919+",
    },
    {
        "key": "moodys_aaa", "name": "Moody's AAA Corp", "category": "rates",
        "native_ccy": "USD", "source_type": "fred", "series_id": "DAAA",
        "return_type": "yield", "notes": "1919+",
    },
]

# Auxiliary series (needed for derived calculations and toggles)
AUX_REGISTRY: list[dict[str, str]] = [
    {
        "key": "us_cpi", "name": "US CPI (All Urban)", "category": "auxiliary",
        "native_ccy": "USD", "source_type": "fred", "series_id": "CPIAUCSL",
        "return_type": "level", "notes": "for real-return adjustment",
    },
    {
        "key": "usdinr", "name": "USD/INR Exchange Rate", "category": "auxiliary",
        "native_ccy": "INR", "source_type": "fred", "series_id": "DEXINUS",
        "return_type": "rate", "notes": "daily → EOP monthly",
    },
    {
        "key": "us_tbill_yld", "name": "3-Month Treasury Bill Rate", "category": "auxiliary",
        "native_ccy": "USD", "source_type": "fred", "series_id": "TB3MS",
        "return_type": "yield", "notes": "secondary market rate",
    },
]

# Combined for iteration
ALL_SERIES = ASSET_REGISTRY + AUX_REGISTRY + RATES_REGISTRY

# Cache directory for parquet files
CACHE_DIR = Path(__file__).resolve().parent.parent / "data" / "markets_history"
# v2: commodity series are stored in their labelled unit (see spec "scale"); older caches mixed
# units across sources and must never be read back.
CACHE_VERSION = "v2"
# Independent World Bank CMO monthly reference (scripts/vendor_wb_cmo.py): supplies verified
# pre-FRED history for commodities and is used by scripts/verify_market_returns.py.
REFERENCE_PATH = Path(__file__).resolve().parent.parent / "data" / "reference" / "wb_cmo_monthly.json"
# Output path
OUTPUT_PATH = Path(__file__).resolve().parent.parent / "docs" / "data" / "market_returns.json"
# Trailing months to refetch on incremental runs.
# 6 months covers the ~5-week FRED publication lag for agriculture series
# AND ensures a run in late Q1 never skips Jan of the current year.
INCREMENTAL_TRAILING_MONTHS = 6


# ─── FRED Fetcher ────────────────────────────────────────────────────────────

# FRED JSON REST endpoint. Talked to directly via urllib (same proven path as
# vol_history.py) instead of the fredapi library: under CI's pandas/numpy
# stack fredapi.get_series raised opaque ValueError(None) for every series,
# silently gutting the rates/cpi sections of market_returns.json while
# continue-on-error kept builds green. The JSON REST works with the same key.
FRED_OBS_BASE = "https://api.stlouisfed.org/fred/series/observations"


def _get_fred_client():
    """Return the FRED API key from env (or None if unset). Named for symmetry
    with the previous fredapi-based client — callers treat None as soft-skip."""
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass  # python-dotenv optional at runtime if env var already set

    api_key = os.environ.get("FRED_API_KEY")
    if not api_key:
        print("ERROR: FRED_API_KEY environment variable not set.")
        print("  Set it in your shell or create a .env file with FRED_API_KEY=your_key")
        return None

    return api_key


def _fetch_fred_series(
    fred,
    series_id: str,
    full_refresh: bool = False,
    existing: pd.Series | None = None,
    scale: float = 1.0,
) -> pd.Series:
    """
    Fetch a FRED series via the JSON REST API (urllib) with monthly EOP
    aggregation.

    `fred` is the API key string returned by _get_fred_client().
    Uses exponential backoff on 429 (rate limit) errors.
    On incremental runs, only fetches from a trailing window and merges.
    """
    params: dict[str, str] = {
        "series_id": series_id,
        "api_key": fred,
        "file_type": "json",
        "frequency": "m",
        "aggregation_method": "eop",
    }

    # Incremental: restrict observation_start to trailing window,
    # but always include Jan 1 of the current calendar year so a run
    # in late Q1 never silently skips January's data point.
    if not full_refresh and existing is not None and not existing.empty:
        last_date = existing.index.max()
        trailing_start = last_date - pd.DateOffset(months=INCREMENTAL_TRAILING_MONTHS)
        year_start = pd.Timestamp(f"{pd.Timestamp.now().year}-01-01")
        start = min(trailing_start, year_start)  # whichever is earlier
        params["observation_start"] = start.strftime("%Y-%m-%d")

    url = f"{FRED_OBS_BASE}?{urllib.parse.urlencode(params)}"
    max_retries = 5
    payload: dict[str, Any] | None = None
    for attempt in range(max_retries + 1):
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                payload = json.loads(resp.read())
            break
        except urllib.error.HTTPError as e:
            if e.code == 429:
                if attempt >= max_retries:
                    print(f"    FAILED after {max_retries} retries: {series_id}")
                    return pd.Series(dtype=float)
                wait = min(2 ** attempt * 0.5, 30)
                print(f"    Rate limited on {series_id}, waiting {wait:.1f}s (attempt {attempt + 1})")
                time.sleep(wait)
            else:
                print(f"    ERROR fetching {series_id}: HTTP {e.code} {e.reason}")
                return pd.Series(dtype=float)
        except Exception as e:
            print(f"    ERROR fetching {series_id}: {e}")
            return pd.Series(dtype=float)

    observations = (payload or {}).get("observations") or []
    rows: list[tuple[pd.Timestamp, float]] = []
    for obs in observations:
        raw = obs.get("value")
        if raw in (None, ".", ""):
            continue  # FRED missing-data marker
        try:
            rows.append((pd.Timestamp(obs["date"]), float(raw)))
        except (KeyError, ValueError, TypeError):
            continue

    data = pd.Series(dict(rows), dtype=float).sort_index() if rows else pd.Series(dtype=float)

    if data.empty:
        # Log empty-fetch evidence so the L1-vs-L2 root-cause discrimination
        # in CI can confirm "yfinance/FRED returned empty" vs "live fetch
        # never ran". Required by design Fix Implementation #6.
        print(f"    EMPTY: fred returned 0 rows for {series_id}")
        return pd.Series(dtype=float)

    if scale != 1.0:
        data = data * scale

    # Merge with existing if incremental
    if not full_refresh and existing is not None and not existing.empty:
        combined = pd.concat([existing, data])
        combined = combined[~combined.index.duplicated(keep="last")]
        return combined.sort_index()

    return data


# ─── yfinance Fetcher ────────────────────────────────────────────────────────

# Tickers known to be intermittently empty from CI runners (Wave-0 diagnostic
# established yfinance is IP-rate-limited from GitHub Actions egress).
# One bounded retry with backoff before degrading to cache.
# Futures tickers (GC=F etc.) are equally rate-limited from CI runners.
_YFINANCE_FLAKY_TICKERS = frozenset({
    # Equity indices
    "^GSPC", "^NDX", "^DJI", "NASDAQCOM",
    # Precious metals futures
    "GC=F",   # Gold
    "SI=F",   # Silver
    "PL=F",   # Platinum
    "PA=F",   # Palladium
})
_YFINANCE_RETRY_BACKOFF_SEC = 1.5

def _fetch_yfinance_series(
    ticker: str,
    full_refresh: bool = False,
    existing: pd.Series | None = None,
    fallback_scale: float = 1.0,
) -> pd.Series:
    """
    Fetch monthly close data from yfinance for international indices.

    Returns a Series indexed by period-end dates with monthly close values.
    """
    try:
        import yfinance as yf
    except ImportError:
        print(f"    ERROR: yfinance not installed. Run: pip install yfinance")
        return pd.Series(dtype=float)

    def _download_close(_ticker: str, period: str = "max", interval: str = "1mo") -> pd.Series:
        try:
            data = yf.download(_ticker, period=period, interval=interval, progress=False)
        except Exception as e:
            print(f"    ERROR fetching {_ticker} from yfinance: {e}")
            return pd.Series(dtype=float)

        if data is None or data.empty:
            return pd.Series(dtype=float)

        if isinstance(data.columns, pd.MultiIndex):
            close = data[("Close", _ticker)] if ("Close", _ticker) in data.columns else data["Close"].iloc[:, 0]
        else:
            close = data["Close"]

        close = close.dropna()
        if hasattr(close.index, 'tz') and close.index.tz is not None:
            close = close.tz_convert(None)
        return close

    incremental = (not full_refresh) and (existing is not None) and (not existing.empty)
    fetch_period = "2y" if incremental else "max"
    if incremental:
        # Gap-aware escalation: a "2y" window cannot bridge a cache that went
        # stale beyond ~20 months (CI cache loss, long-disabled series). The
        # old code silently merged a 2y fetch against an older max() and left
        # a permanent hole in the middle of the series.
        months_stale = (pd.Timestamp.now().normalize() - existing.index.max().normalize()).days / 30.4
        if months_stale > 20:
            print(f"    WARN: cache for {ticker} is {months_stale:.0f} months stale — escalating to full backfill")
            fetch_period = "max"

    close = _download_close(ticker, period=fetch_period)

    try:
        daily = _download_close(ticker, period=fetch_period, interval="1d")
    except Exception as e:
        print(f"    WARN: daily gap-fill fetch failed for {ticker}: {e}")
        daily = pd.Series(dtype=float)

    if daily is not None and not daily.empty:
        daily_monthly = daily.resample("ME", label="right").last().dropna()
        if not daily_monthly.empty:
            if close is None or close.empty:
                close = daily_monthly
            else:
                close_snapped = close.copy()
                close_snapped.index = close_snapped.index.to_period("M").to_timestamp("M")
                combined = pd.concat([close_snapped, daily_monthly])
                combined = combined[~combined.index.duplicated(keep="last")]
                close = combined.sort_index()
            print(f"    gap-fill: merged daily→monthly ({len(daily_monthly)} months) for {ticker}")

    close = close if close is not None else pd.Series(dtype=float)

    if (close is None or close.empty) and ticker in _YFINANCE_FLAKY_TICKERS:
        print(f"    RETRY: yfinance empty for {ticker}, waiting "
              f"{_YFINANCE_RETRY_BACKOFF_SEC}s before one retry")
        time.sleep(_YFINANCE_RETRY_BACKOFF_SEC)
        close = _download_close(ticker, period=fetch_period)

    if close is None or close.empty:
        print(f"    EMPTY: yfinance returned 0 rows for {ticker}")
        return pd.Series(dtype=float)

    if fallback_scale != 1.0:
        close = close * fallback_scale

    if not full_refresh and existing is not None and not existing.empty:
        combined = pd.concat([existing, close])
        combined = combined[~combined.index.duplicated(keep="last")]
        return combined.sort_index()

    return close


# ─── Source splicing helpers ─────────────────────────────────────────────────

def _to_month_end_series(data: pd.Series) -> pd.Series:
    """Collapse any daily/monthly series to one value per month (the last), indexed at month-end."""
    if data is None or data.empty:
        return pd.Series(dtype=float)
    s = data.dropna()
    s = s[~s.index.duplicated(keep="last")].sort_index()
    idx = pd.DatetimeIndex(s.index)
    out = s.groupby(idx.to_period("M")).last()
    out.index = out.index.to_timestamp("M")
    return out.astype(float)


def _fetch_fred_csv(series_id: str, scale: float = 1.0) -> pd.Series:
    """Public FRED CSV (no API key). Used when the API is unavailable so FRED stays the authority."""
    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={urllib.parse.quote(series_id)}"
    try:
        try:
            import requests  # noqa: PLC0415 - FRED disconnects plain urllib clients
            resp = requests.get(url, timeout=60, headers={"User-Agent": "conviction-labs-markets/1.0"})
            resp.raise_for_status()
            text = resp.text
        except ImportError:
            with urllib.request.urlopen(url, timeout=60) as r:  # noqa: S310 - fixed https host
                text = r.read().decode("utf-8")
    except Exception as exc:  # network failure -> caller falls back to cache
        print(f"    FRED CSV unavailable for {series_id}: {type(exc).__name__}")
        return pd.Series(dtype=float)
    rows = []
    for line in text.splitlines()[1:]:
        parts = line.split(",")
        if len(parts) == 2 and parts[1] not in ("", "."):
            try:
                rows.append((pd.Timestamp(parts[0]), float(parts[1])))
            except ValueError:
                continue
    if not rows:
        return pd.Series(dtype=float)
    data = pd.Series(dict(rows)).sort_index()
    return data * scale if scale != 1.0 else data


def _level_matched_extension(core: pd.Series, ext: pd.Series, key: str = "") -> pd.Series:
    """Append months after the core's last month from `ext`, rescaled to the core's level.

    The factor is the median core/ext ratio over up to 12 overlapping months; it must be stable
    (max/min <= 1.15) or the extension is skipped. No hard-coded unit constants: a futures quote in
    cents, $/lb or $/bu lands on the core's unit automatically, and a wrong unit can't slip in.
    """
    if core is None or core.empty or ext is None or ext.empty:
        return core
    ext = _to_month_end_series(ext)
    overlap = core.index.intersection(ext.index)
    overlap = overlap[-12:]
    if len(overlap) < 3:
        print(f"    extension skipped for {key}: only {len(overlap)} overlapping months")
        return core
    ratios = (core.loc[overlap] / ext.loc[overlap]).replace([float("inf"), -float("inf")], float("nan")).dropna()
    ratios = ratios[ratios > 0]
    if len(ratios) < 3 or ratios.max() / ratios.min() > 1.15:
        print(f"    extension skipped for {key}: unstable level ratio ({ratios.min():.4g}..{ratios.max():.4g})")
        return core
    k = float(ratios.median())
    tail = ext[ext.index > core.index.max()] * k
    if tail.empty:
        return core
    print(f"    extended {key} by {len(tail)} month(s) to {tail.index.max().strftime('%Y-%m')} (level factor {k:.6g})")
    return pd.concat([core, tail]).sort_index()


_REFERENCE_CACHE: dict | None = None


def _reference_series() -> dict:
    global _REFERENCE_CACHE
    if _REFERENCE_CACHE is None:
        try:
            _REFERENCE_CACHE = json.loads(REFERENCE_PATH.read_text(encoding="utf-8")).get("series", {})
        except Exception:
            _REFERENCE_CACHE = {}
    return _REFERENCE_CACHE


def apply_reference_history(key: str, merged: list[list], core: list[list]) -> list[list]:
    """Replace history before the live core with the independent World Bank series.

    `core` is this run's authoritative series (FRED / futures). Every month before the core's
    first month is rebuilt from the World Bank CMO reference, rescaled to the core's level by the
    median ratio over the first 24 overlapping months (must be stable: p90/p10 <= 1.35, else the
    older months are dropped rather than guessed). Anything older than the reference (e.g. gold
    before 1960) is kept from the existing deep history only if it joins the reference smoothly.
    """
    ref = _reference_series().get(key)
    if not ref or not core:
        return merged
    refm = {ym: float(v) for ym, v in ref.get("monthly", []) if v}
    coremap = {ym: float(v) for ym, v in core if v}
    core_start = min(coremap)
    overlap = [ym for ym in sorted(coremap) if ym in refm][:24]
    if len(overlap) < 12:
        return merged
    ratios = sorted(coremap[ym] / refm[ym] for ym in overlap)
    k = ratios[len(ratios) // 2]
    if ratios[int(0.9 * (len(ratios) - 1))] / ratios[int(0.1 * (len(ratios) - 1))] > 1.35:
        print(f"  REFERENCE: {key} level ratio vs World Bank unstable; dropping pre-{core_start} history")
        return [m for m in merged if m[0] >= core_start]
    ref_pre = [[ym, round(refm[ym] * k, 6)] for ym in sorted(refm) if ym < core_start]
    ref_start = min(refm)
    older = [m for m in merged if m[0] < ref_start and m[1]]
    if older:
        merged_map = {ym: v for ym, v in merged if v}
        joint = [ym for ym in sorted(refm) if ym < core_start and ym in merged_map][:24]
        if len(joint) >= 6:
            jr = sorted(merged_map[ym] / (refm[ym] * k) for ym in joint)
            jk = jr[len(jr) // 2]
            if jr[-1] / jr[0] <= 1.35:
                older = [[ym, round(v / jk, 6)] for ym, v in older]
            else:
                older = []
        else:
            older = []
    out = older + ref_pre + [m for m in merged if m[0] >= core_start]
    print(f"  REFERENCE: {key} history before {core_start} from World Bank CMO "
          f"({len(ref_pre)} months, level factor {k:.6g}){' + ' + str(len(older)) + ' older months' if older else ''}")
    return out


# ─── Cache (Parquet) ─────────────────────────────────────────────────────────

def _read_cache(key: str) -> pd.Series | None:
    """Read cached parquet for a series. Returns None if not found."""
    path = CACHE_DIR / f"{key}.{CACHE_VERSION}.parquet"
    if not path.exists():
        return None
    try:
        df = pd.read_parquet(path)
        if "value" in df.columns:
            s = df["value"]
            s.index = pd.to_datetime(df.index)
            return s
        return None
    except Exception:
        return None


def _write_cache(key: str, data: pd.Series) -> None:
    """Write series to parquet cache."""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame({"value": data})
    df.to_parquet(CACHE_DIR / f"{key}.{CACHE_VERSION}.parquet")


# ─── Series → YYYY-MM dict ──────────────────────────────────────────────────

def _series_to_monthly_dict(data: pd.Series) -> dict[str, float]:
    """
    Convert a pandas Series with datetime index to {YYYY-MM: value} dict.

    Rounds values to 4 decimal places. Drops NaN entries.
    """
    if data.empty:
        return {}
    data = data.dropna()
    out = {}
    for dt, val in data.items():
        key = pd.Timestamp(dt).strftime("%Y-%m")
        out[key] = round(float(val), 4)
    return out


# ─── Main Fetch Logic ────────────────────────────────────────────────────────

def fetch_all(
    assets: list[str] | None = None,
    full_refresh: bool = False,
    dry_run: bool = False,
) -> dict[str, pd.Series]:
    """
    Fetch all (or filtered) series from FRED/yfinance.

    Args:
        assets: If provided, only fetch these asset keys.
        full_refresh: If True, ignore cache and fetch full history.
        dry_run: If True, print the plan and return empty dict.

    Returns:
        Dict mapping series key → pandas Series of monthly close values.
    """
    # Filter registry if --assets specified
    series_to_fetch = ALL_SERIES
    if assets:
        asset_set = set(a.lower().strip() for a in assets)
        series_to_fetch = [s for s in ALL_SERIES if s["key"] in asset_set]
        missing = asset_set - {s["key"] for s in series_to_fetch}
        if missing:
            print(f"  WARNING: Unknown asset keys: {', '.join(sorted(missing))}")

    # Print fetch plan
    fred_series = [s for s in series_to_fetch if s["source_type"] == "fred"]
    yf_series = [s for s in series_to_fetch if s["source_type"] == "yfinance"]
    mode = "FULL REFRESH" if full_refresh else "INCREMENTAL (trailing 3 months)"

    print(f"\nFetch plan ({mode}):")
    print(f"  FRED series:     {len(fred_series)}")
    for s in fred_series:
        print(f"    {s['key']:20s} → {s['series_id']}")
    print(f"  yfinance series: {len(yf_series)}")
    for s in yf_series:
        print(f"    {s['key']:20s} → {s['series_id']}")
    print(f"  Total:           {len(series_to_fetch)} series")

    if dry_run:
        print("\n  --dry-run: exiting without fetching.")
        return {}

    # Initialise FRED client (only if we have FRED series to fetch).
    # If the API key is missing or the client fails to initialise, we DO NOT
    # abort — we simply skip the FRED-only series and proceed with yfinance
    # plus any cached parquet from previous runs. This is the "self-living"
    # contract: a single external dependency hiccup must never collapse the
    # whole live merge. The build step in CI also has continue-on-error, but
    # we'd rather complete every series we CAN reach than emit nothing.
    fred = None
    fred_skipped = False
    if fred_series:
        fred = _get_fred_client()
        if fred is None:
            fred_skipped = True
            print(f"\n  ⚠ FRED unavailable — {len(fred_series)} FRED series will fall back to "
                  f"on-disk parquet cache (charter v2 Part 2: soft-skip, never sys.exit).")

    results: dict[str, pd.Series] = {}
    fetched_live  = 0   # series we actually pulled fresh from upstream
    served_cache  = 0   # series we served from local parquet cache after upstream failure
    no_data       = 0   # series with neither live nor cached data

    for i, spec in enumerate(series_to_fetch):
        key = spec["key"]
        source_type = spec["source_type"]
        series_id = spec["series_id"]

        # Load existing cache for incremental (and as a fallback on failure)
        existing = None if full_refresh else _read_cache(key)
        cached_points = len(existing) if existing is not None else 0

        print(f"\n  [{i + 1}/{len(series_to_fetch)}] {key} ({source_type}:{series_id})"
              f" — cached: {cached_points} pts")

        # ── Per-series resilience: any single fetch exception is logged and
        # ── degrades to cache, never propagates and never kills the loop.
        data = pd.Series(dtype=float)
        try:
            fallback_scale = spec.get("fallback_scale", 1.0)
            if source_type == "fred":
                # FRED is the authority for every month it covers, in one unit (spec "scale").
                # API first; if the API is unavailable, the public CSV; never a futures series
                # with a guessed unit constant in its place.
                fred_scale = spec.get("scale", 1.0)
                if fred is not None:
                    data = _fetch_fred_series(fred, series_id, full_refresh, existing, scale=fred_scale)
                if data is None or data.empty:
                    print(f"    FRED API unavailable for {series_id}; trying public CSV")
                    data = _fetch_fred_csv(series_id, scale=fred_scale)
                    if data is not None and not data.empty and existing is not None and not existing.empty and not full_refresh:
                        data = pd.concat([existing, data])
                        data = data[~data.index.duplicated(keep="last")].sort_index()
                if data is not None and not data.empty:
                    data = _to_month_end_series(data)
                    # Freshness: extend past FRED's last month with the futures series, rescaled to
                    # FRED's level over the overlap (no hard-coded unit factors).
                    if spec.get("fallback_series_id"):
                        yf_data = _fetch_yfinance_series(spec["fallback_series_id"], full_refresh=True, existing=None, fallback_scale=1.0)
                        data = _level_matched_extension(data, yf_data, key)
            elif source_type == "yfinance":
                data = _fetch_yfinance_series(series_id, full_refresh, existing, fallback_scale=fallback_scale)
            else:
                print(f"    SKIP: unknown source_type '{source_type}'")
                continue
        except Exception as e:
            # Per-series isolation. Charter v2 Part 3: external-data failures
            # (network blips, JSON shape changes, library bugs) must never
            # block the rest of the build.
            print(f"    ERROR: {type(e).__name__}: {e}  — degrading to cache")
            data = pd.Series(dtype=float)

        if data is not None and not data.empty:
            try:
                _write_cache(key, data)
            except Exception as e:
                print(f"    WARN: could not refresh cache: {e}")
            results[key] = data
            fetched_live += 1
            print(f"    OK (live): {len(data)} pts"
                  f" ({pd.Timestamp(data.index.min()).strftime('%Y-%m')}"
                  f" → {pd.Timestamp(data.index.max()).strftime('%Y-%m')})")
        else:
            # Live fetch failed or returned empty — fall back to cache
            if existing is not None and not existing.empty:
                results[key] = existing
                served_cache += 1
                print(f"    OK (cache): {len(existing)} pts (live unavailable)")
            else:
                no_data += 1
                print(f"    WARNING: no live data and no cache — series will be missing")

        # Rate-limit pause between sequential fetches
        if i < len(series_to_fetch) - 1:
            time.sleep(0.1)

    print(f"\n  ── Live merge summary ──")
    print(f"    {fetched_live:3d} series fetched live")
    print(f"    {served_cache:3d} series served from cache fallback")
    print(f"    {no_data:3d} series with no data (cold-start gaps)")
    if fred_skipped:
        print(f"    ⚠ FRED was skipped this run — set FRED_API_KEY in CI secrets to enable live FRED fetches.")
    return results


# ─── Validation ──────────────────────────────────────────────────────────────

def validate(results: dict[str, pd.Series]) -> bool:
    """
    Validate fetched data. Returns True if all checks pass.

    Checks:
        - Each series is non-empty
        - Warns if series has <10 data points
    """
    print("\nValidation:")
    all_ok = True

    for spec in ALL_SERIES:
        key = spec["key"]
        data = results.get(key)
        if data is None or data.empty:
            # Try loading from cache
            data = _read_cache(key)

        if data is None or data.empty:
            print(f"  FAIL: {key} — no data")
            all_ok = False
        elif len(data) < 10:
            print(f"  WARN: {key} — only {len(data)} data points")
        else:
            print(f"  OK:   {key} — {len(data)} pts")

    return all_ok


# ─── Build Output JSON ───────────────────────────────────────────────────────

def sanitize_monthly_series(monthly: list[list[Any]], key: str = "") -> list[list[Any]]:
    """Sanitize monthly price series to eliminate unit-mismatch anomalies (>300% or <-67% MoM jumps)."""
    if len(monthly) < 2:
        return monthly

    # Unit conversion now happens exactly once, at fetch time (spec "scale"), and pre-FRED history
    # comes from the World Bank reference. The old per-commodity guesses ("x1000 if below 100")
    # re-scaled correct values whenever a unit changed, so they are retired.
    unit_scales: dict = {}
    # Single-month glitches (a point off by a unit factor that BOTH neighbours contradict) are still
    # repaired for these commodities; a real move doesn't revert the next month, so it is kept.
    repair_keys = {"cocoa", "sugar", "coffee", "cotton", "copper", "wheat", "corn", "soybeans"}

    scale_fn = unit_scales.get(key)
    fixed = []
    for ym, p in monthly:
        if p is not None and scale_fn:
            p = scale_fn(p)
        fixed.append([ym, round(float(p), 4) if p is not None else p])

    sanitized = [fixed[0]]
    repairs = 0
    for i in range(1, len(fixed)):
        ym, p = fixed[i]
        prev_ym, prev_p = sanitized[-1]
        if prev_p and prev_p > 0 and p and p > 0:
            ratio = p / prev_p
            if (ratio > 3.0 or ratio < 0.33) and key in repair_keys:
                # Shock-preserving guard: a candidate factor is only accepted
                # when BOTH neighbours agree it was a unit error, not a real
                # move. A genuine >3x commodity jump has next-month prices at
                # the NEW level; a unit error reverts immediately. Without the
                # lookahead this loop rescaled real sugar/coffee shocks by 45x.
                next_p = fixed[i + 1][1] if i + 1 < len(fixed) else None
                for factor in [1000.0, 1 / 1000.0, 45.359237, 1 / 45.359237, 100.0, 1 / 100.0, 2204.6226, 1 / 2204.6226]:
                    cand_p = p * factor
                    cand_ratio = cand_p / prev_p
                    if not (0.5 <= cand_ratio <= 2.0):
                        continue
                    if next_p is not None and next_p > 0:
                        # The following month must sit near the repaired level
                        # (raw, or raw passed through the same unit scale fn —
                        # scale_fn already applied above, so `next_p` here is
                        # the scaled value from `fixed`).
                        follow_ratio = next_p / cand_p
                        if not (0.5 <= follow_ratio <= 2.0):
                            continue
                    print(f"  UNIT SANITIZER: {key} {ym} rescaled {p} → {cand_p:.4f} (factor {factor})")
                    p = cand_p
                    repairs += 1
                    break
        sanitized.append([ym, p])
    if repairs:
        print(f"  UNIT SANITIZER: {key} — {repairs} point(s) rescaled")
    if key in _equity_keys():
        sanitized = repair_index_splices(sanitized, key)
    return sanitized


def _equity_keys() -> set[str]:
    return {a["key"] for a in ASSET_REGISTRY if a.get("category") == "equity"}


def repair_index_splices(monthly: list[list[Any]], key: str = "") -> list[list[Any]]:
    """Two sources joined on different index bases (e.g. DAX: a deep-history series near 30,000 in
    Nov 1987, then Yahoo's ^GDAXI at 1,005 from Dec 1987). No equity index moves 5x in a month, so a
    one-month ratio above 5 or below 0.2 that the next month confirms is a change of base: every
    earlier point is rescaled onto the newer base and that month's return is taken as zero."""
    out = [list(x) for x in monthly]
    for i in range(1, len(out)):
        prev_p, p = out[i - 1][1], out[i][1]
        if not prev_p or not p or prev_p <= 0 or p <= 0:
            continue
        ratio = p / prev_p
        if 0.2 <= ratio <= 5.0:
            continue
        nxt = out[i + 1][1] if i + 1 < len(out) else None
        if nxt is None or nxt <= 0 or not (0.5 <= nxt / p <= 2.0):
            continue                       # the new level must be confirmed by the next month
        before = out[i - 2][1] if i >= 2 else None
        if before is not None and before > 0 and not (0.5 <= prev_p / before <= 2.0):
            continue                       # the old level must be stable too (else prev is a glitch)
        for j in range(i):
            if out[j][1] is not None:
                out[j][1] = round(out[j][1] * ratio, 4)
        print(f"  SPLICE REPAIR: {key} {out[i][0]} base change x{ratio:.5f}; earlier history rescaled")
    return out


def build_output(
    results: dict[str, pd.Series],
    existing: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Build the market_returns.json structure from fetched data.

    Emits the §2.3 canonical contract shape so it is compatible with
    ingest_markets_xl.py and the dashboard JavaScript:
    {
      "asof": "YYYY-MM",
      "generated_utc": "...",
      "assets": { key: { "meta": {...}, "monthly": [[YYYY-MM, val], ...] } },
      "fx":    { "USDINR": [[YYYY-MM, val], ...], ... },
      "cpi":   { "US": [[YYYY-MM, val], ...] },
      "rates": { key: { "meta": {...}, "values": [[YYYY-MM, val], ...] } },
      "events": [...]
    }

    Key changes vs old format:
    - assets use "monthly" (sorted list of [YYYY-MM, val]) not "close" (dict)
    - FX series go into top-level "fx" section (not inside "assets")
    - CPI goes into top-level "cpi" section (not inside "aux")
    - rates use "values" as sorted list of [YYYY-MM, val]
    - "asof" field added

    This function MERGES with the existing JSON so that Excel deep-history
    (gold from 1833, S&P from 1871) is preserved when markets_history.py
    only fetches recent data.
    """
    from datetime import date as _date
    from conviction.ingest_markets_xl import (
        EVENTS as _EVENTS,
        load_existing as _load_xl_existing,
        merge_monthly as _merge_monthly_fn,
    )

    # Load existing JSON to preserve Excel deep-history
    existing = _load_xl_existing(OUTPUT_PATH)
    existing_assets = existing.get("assets", {})

    def _to_monthly_list(data: pd.Series) -> list[list]:
        """Convert pandas Series with datetime index to sorted [[YYYY-MM, val]] list."""
        if data is None or data.empty:
            return []
        result = []
        for dt, val in data.items():
            if pd.isna(val):
                continue
            ym = pd.Timestamp(dt).strftime("%Y-%m")
            result.append([ym, round(float(val), 4)])
        return sorted(result, key=lambda x: x[0])

    assets_out: dict[str, Any] = {}
    fx_out: dict[str, list] = existing.get("fx", {})
    cpi_out: dict[str, list] = existing.get("cpi", {})
    rates_out: dict[str, Any] = {}

    # ── Asset series (price data) ─────────────────────────────────────────
    for spec in ASSET_REGISTRY:
        key = spec["key"]
        return_type = spec.get("return_type", "price")

        # Skip FX series — they go into the fx section
        if return_type == "fx":
            continue

        data = results.get(key)
        if data is None or data.empty:
            data = _read_cache(key)
        if data is None or data.empty:
            # No live data and no cache — fall through to the Excel-seeded
            # existing entry so the deep-history months stay on the page.
            #
            # Honest-source path (design Fix Implementation #7): when the
            # existing entry still carries the Mega_Markets_Historical Excel
            # label, mark `meta._live_holdout = True` so the verdict block
            # in conviction/build.py (Task 3.5) can name this asset as a
            # genuine holdout. We DO NOT modify the `source` label — the
            # Excel label is honest when no live data is available.
            #
            # Scope: this loop only iterates ASSET_REGISTRY, every entry of
            # which has source_type ∈ {yfinance, fred}. So any asset that
            # falls through here is by construction a registry-source asset
            # whose live fetch is genuinely unavailable in this run — which
            # is the user-agreed widened holdout scope (Wave-0 finding).
            if key in existing_assets:
                existing_entry = existing_assets[key]
                existing_meta = (existing_entry or {}).get("meta") or {}
                existing_source = str(existing_meta.get("source", ""))
                if existing_source.startswith("Mega_Markets_Historical"):
                    # Shallow copy to avoid mutating the loaded `existing`
                    # JSON object (defensive: it may be re-read elsewhere).
                    new_meta = dict(existing_meta)
                    new_meta["_live_holdout"] = True
                    new_entry = dict(existing_entry)
                    new_entry["meta"] = new_meta
                    assets_out[key] = new_entry
                else:
                    assets_out[key] = existing_entry
            continue

        # Apply FX inversion if needed
        if spec.get("invert"):
            data = 1.0 / data.replace(0, float("nan"))

        new_monthly = _to_monthly_list(data)
        if not new_monthly:
            # data was non-empty but every row dropped (all NaN). Treat
            # identically to the empty-fetch case above: keep Excel
            # deep-history and mark the live-holdout sentinel.
            if key in existing_assets:
                existing_entry = existing_assets[key]
                existing_meta = (existing_entry or {}).get("meta") or {}
                existing_source = str(existing_meta.get("source", ""))
                if existing_source.startswith("Mega_Markets_Historical"):
                    new_meta = dict(existing_meta)
                    new_meta["_live_holdout"] = True
                    new_entry = dict(existing_entry)
                    new_entry["meta"] = new_meta
                    assets_out[key] = new_entry
                else:
                    assets_out[key] = existing_entry
            continue

        # Merge with existing deep-history from Excel
        if key in existing_assets:
            existing_monthly = existing_assets[key].get("monthly", [])
            # Convert old "close" dict format if present
            if not existing_monthly and "close" in existing_assets[key]:
                existing_monthly = sorted(
                    [[ym, v] for ym, v in existing_assets[key]["close"].items()],
                    key=lambda x: x[0]
                )
            merged = _merge_monthly_fn(existing_monthly, new_monthly)
        else:
            merged = new_monthly

        merged = sanitize_monthly_series(merged, key=key)
        # History before this run's authoritative core comes from the World Bank reference.
        merged = apply_reference_history(key, merged, new_monthly)

        sorted_months = [m[0] for m in merged]
        assets_out[key] = {
            "meta": {
                "name":        spec["name"],
                "category":    spec["category"],
                "native_ccy":  spec["native_ccy"],
                "source":      f"{spec['source_type']}:{spec['series_id']}",
                "return_type": return_type,
                "first":       sorted_months[0],
                "last":        sorted_months[-1],
                "notes":       spec.get("notes", ""),
            },
            "monthly": merged,
        }

    # Preserve any Excel-only assets not in FRED/yfinance registry
    for key, val in existing_assets.items():
        if key not in assets_out:
            val = dict(val)
            if "monthly" in val:
                val["monthly"] = sanitize_monthly_series(val["monthly"], key=key)
            assets_out[key] = val

    # ── FX series → top-level "fx" section ───────────────────────────────
    for spec in ASSET_REGISTRY:
        if spec.get("return_type") != "fx":
            continue
        key = spec["key"]
        data = results.get(key)
        if data is None or data.empty:
            data = _read_cache(key)
        if data is None or data.empty:
            continue
        if spec.get("invert"):
            data = 1.0 / data.replace(0, float("nan"))
        new_monthly = _to_monthly_list(data)
        if not new_monthly:
            continue
        # Map asset key to FX pair name (e.g. fx_usdinr → USDINR)
        pair = key.replace("fx_", "").upper()
        existing_fx = fx_out.get(pair, [])
        fx_out[pair] = _merge_monthly_fn(existing_fx, new_monthly)

    # ── CPI → top-level "cpi" section ────────────────────────────────────
    for spec in AUX_REGISTRY:
        if spec["key"] != "us_cpi":
            continue
        data = results.get("us_cpi")
        if data is None or data.empty:
            data = _read_cache("us_cpi")
        if data is not None and not data.empty:
            new_monthly = _to_monthly_list(data)
            existing_cpi = cpi_out.get("US", [])
            cpi_out["US"] = _merge_monthly_fn(existing_cpi, new_monthly)

    # ── Rates → top-level "rates" section ────────────────────────────────
    for spec in RATES_REGISTRY:
        key = spec["key"]
        data = results.get(key)
        if data is None or data.empty:
            data = _read_cache(key)
        if data is None or data.empty:
            # Preserve existing
            if key in existing.get("rates", {}):
                rates_out[key] = existing["rates"][key]
            continue

        new_monthly = _to_monthly_list(data)
        if not new_monthly:
            if key in existing.get("rates", {}):
                rates_out[key] = existing["rates"][key]
            continue

        # Merge with existing
        existing_rate = existing.get("rates", {}).get(key, {})
        existing_vals = existing_rate.get("values", [])
        # Convert old dict format if present
        if not existing_vals and isinstance(existing_rate.get("values"), dict):
            existing_vals = sorted(
                [[ym, v] for ym, v in existing_rate["values"].items()],
                key=lambda x: x[0]
            )
        merged_vals = _merge_monthly_fn(existing_vals, new_monthly)
        sorted_months = [m[0] for m in merged_vals]
        rates_out[key] = {
            "meta": {
                "name":        spec["name"],
                "category":    "rates",
                "native_ccy":  spec["native_ccy"],
                "source":      f"{spec['source_type']}:{spec['series_id']}",
                "return_type": "yield",
                "first":       sorted_months[0],
                "last":        sorted_months[-1],
                "notes":       spec.get("notes", ""),
            },
            "values": merged_vals,
        }

    # Derived 10Y-2Y spread
    if "us_10y" in rates_out and "us_2y" in rates_out:
        v10 = {m: v for m, v in rates_out["us_10y"]["values"]}
        v2  = {m: v for m, v in rates_out["us_2y"]["values"]}
        spread_list = sorted(
            [[m, round(v10[m] - v2[m], 4)] for m in v10 if m in v2 and v10[m] is not None and v2[m] is not None],
            key=lambda x: x[0]
        )
        if spread_list:
            rates_out["spread_10y_2y"] = {
                "meta": {
                    "name": "10Y–2Y Spread", "category": "rates",
                    "native_ccy": "USD", "source": "derived:GS10-GS2",
                    "return_type": "yield",
                    "first": spread_list[0][0], "last": spread_list[-1][0],
                    "notes": "10Y Treasury minus 2Y Treasury yield",
                },
                "values": spread_list,
            }

    # Compute asof = max last date across ALL sources (assets, fx, cpi, rates)
    all_lasts = [v["meta"]["last"] for v in assets_out.values() if v.get("meta", {}).get("last")]
    # Include fx section lasts
    for pair_data in fx_out.values():
        if pair_data:
            all_lasts.append(pair_data[-1][0])
    # Include cpi section lasts
    for cpi_data in cpi_out.values():
        if cpi_data:
            all_lasts.append(cpi_data[-1][0])
    # Include rates section lasts
    for rate_data in rates_out.values():
        if isinstance(rate_data, dict) and rate_data.get("meta", {}).get("last"):
            all_lasts.append(rate_data["meta"]["last"])
    asof = max(all_lasts) if all_lasts else _date.today().strftime("%Y-%m")

    return {
        "asof":          asof,
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "assets":        assets_out,
        "fx":            fx_out,
        "cpi":           cpi_out,
        "rates":         rates_out,
        "events":        _EVENTS,
    }


def write_output(output: dict[str, Any], path: Path | None = None) -> None:
    """Write the market_returns.json file atomically."""
    path = path or OUTPUT_PATH
    _write_json_atomic(path, _dumps(output, separators=(",", ":")))
    print(f"\nWrote: {path} ({path.stat().st_size / 1024:.1f} KB)")


# ─── CLI ─────────────────────────────────────────────────────────────────────

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="conviction.markets_history",
        description="Fetch monthly market close data from FRED/yfinance and build market_returns.json",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignore cache and fetch full history for all series.",
    )
    parser.add_argument(
        "--assets",
        type=str,
        default=None,
        help="Comma-separated list of asset keys to fetch (e.g. sp500,gold). Default: all.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the fetch plan and exit without fetching.",
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="Validate existing cached data without fetching.",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help=f"Output path for market_returns.json. Default: {OUTPUT_PATH}",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Entry point for python -m conviction.markets_history."""
    args = parse_args(argv)

    print("═" * 60)
    print("  Conviction Labs — Markets History Builder")
    print("═" * 60)

    assets = [a.strip() for a in args.assets.split(",")] if args.assets else None
    output_path = Path(args.output) if args.output else OUTPUT_PATH

    # --validate-only: check cached data and exit
    if args.validate_only:
        # Load all from cache
        results = {}
        for spec in ALL_SERIES:
            cached = _read_cache(spec["key"])
            if cached is not None:
                results[spec["key"]] = cached
        ok = validate(results)
        return 0 if ok else 1

    # Fetch data
    results = fetch_all(
        assets=assets,
        full_refresh=args.full_refresh,
        dry_run=args.dry_run,
    )

    if args.dry_run:
        return 0

    # Validate
    ok = validate(results)
    if not ok:
        print("\n  WARNING: Some series have no data. Output may be incomplete.")

    # Build and write JSON
    output = build_output(results)
    asset_count = len(output["assets"])
    rates_count = len(output.get("rates", {}))
    fx_count = len(output.get("fx", {}))
    print(f"\nBuilt output: {asset_count} assets, {rates_count} rate series, {fx_count} FX pairs")

    write_output(output, output_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
