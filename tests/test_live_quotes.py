"""Unit tests for fast parallel Yahoo v8 live ETF quote fetcher."""

from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from scripts import fetch_live_quotes as flq


def _make_v8_1d_payload(
    symbol: str,
    closes: list[float],
    volumes: list[int],
    reg_price: float,
    prev_close: float,
    reg_open: float = 100.0,
    reg_high: float = 105.0,
    reg_low: float = 99.0,
    reg_vol: int = 5_000_000,
    reg_ts: int = 1796580000,
    start_date: dt.date = dt.date(2026, 11, 10),
    meta_extra: dict | None = None,
    splits: dict | None = None,
) -> dict:
    timestamps = []
    d = start_date
    while len(timestamps) < len(closes):
        if d.weekday() < 5:
            ts = int(dt.datetime(d.year, d.month, d.day, 14, 30, tzinfo=dt.timezone.utc).timestamp())
            timestamps.append(ts)
        d += dt.timedelta(days=1)

    meta = {
        "symbol": symbol,
        "regularMarketPrice": reg_price,
        "regularMarketPreviousClose": prev_close,
        "previousClose": prev_close,
        "chartPreviousClose": prev_close,
        "regularMarketOpen": reg_open,
        "regularMarketDayHigh": reg_high,
        "regularMarketDayLow": reg_low,
        "regularMarketVolume": reg_vol,
        "regularMarketTime": reg_ts,
    }
    if meta_extra:
        meta.update(meta_extra)

    result = {
        "meta": meta,
        "timestamp": timestamps,
        "indicators": {
            "quote": [
                {
                    "open": [c * 0.99 for c in closes],
                    "high": [c * 1.02 for c in closes],
                    "low": [c * 0.98 for c in closes],
                    "close": closes,
                    "volume": volumes,
                }
            ]
        },
    }
    if splits is not None:
        result["events"] = {"splits": splits}
    return {"chart": {"result": [result], "error": None}}


def _make_v8_1m_payload(closes: list[float], volumes: list[int], timestamps: list[int]) -> dict:
    return {
        "chart": {
            "result": [
                {
                    "meta": {},
                    "timestamp": timestamps,
                    "indicators": {
                        "quote": [
                            {
                                "open": closes,
                                "high": [c * 1.01 for c in closes],
                                "low": [c * 0.99 for c in closes],
                                "close": closes,
                                "volume": volumes,
                            }
                        ]
                    },
                }
            ],
            "error": None,
        }
    }


def test_build_live_quotes_payload_rth_schema_and_metrics(monkeypatch):
    """Verify RTH v8 chart payload parsing, 20d avg volume, rvol, dollar_vol, and schema."""
    # Mon 2026-12-07 11:00 EST -> 2026-12-07 16:00 UTC (INTRADAY)
    frozen_utc = dt.datetime(2026, 12, 7, 16, 0, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(flq, "_utcnow", lambda: frozen_utc)

    closes = [70.0] * 19 + [74.0]
    volumes = [2_000_000] * 20
    payload_tqqq = _make_v8_1d_payload(
        "TQQQ",
        closes=closes,
        volumes=volumes,
        reg_price=77.70,
        prev_close=74.0,
        reg_open=75.0,
        reg_high=78.10,
        reg_low=74.80,
        reg_vol=4_000_000,
        reg_ts=int(frozen_utc.timestamp()),
        start_date=dt.date(2026, 11, 9),
    )

    with patch.object(flq, "_fetch_chart_json", return_value=payload_tqqq):
        out = flq.build_live_quotes_payload(["TQQQ"], max_workers=2)

    assert set(out.keys()) == {
        "schema_version",
        "updated_utc",
        "asof_et",
        "session",
        "session_label",
        "market_open",
        "trade_date",
        "universe_count",
        "quotes",
    }
    assert out["schema_version"] == 1
    assert out["session"] == "INTRADAY"
    assert out["market_open"] is True
    assert out["trade_date"] == "2026-12-07"
    assert out["universe_count"] == 1

    q = out["quotes"]["TQQQ"]
    assert set(q.keys()) == {
        "price",
        "prev_close",
        "chg_pct",
        "open",
        "high",
        "low",
        "volume",
        "avg_vol_20d",
        "rvol",
        "dollar_vol",
        "split_pending",
        "ts",
    }
    assert q["price"] == 77.7
    assert q["prev_close"] == 74.0
    assert q["chg_pct"] == 5.0
    assert q["volume"] == 4_000_000
    assert q["avg_vol_20d"] == 2_000_000
    assert q["rvol"] == 2.0
    assert q["dollar_vol"] == int(round(77.7 * 4_000_000))
    assert q["split_pending"] is False
    assert q["ts"] == int(frozen_utc.timestamp())


def test_overnight_uses_1m_prepost_fallback_ignoring_stale_postmarket_meta(monkeypatch):
    """During OVERNIGHT (Sun 22:00 EST), stale Friday postMarketTime triggers 1m includePrePost fallback."""
    # Sun 2026-12-06 22:00 EST = 2026-12-07 03:00 UTC -> trade_date Mon 2026-12-07
    frozen_utc = dt.datetime(2026, 12, 7, 3, 0, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(flq, "_utcnow", lambda: frozen_utc)

    fri_post_ts = int(dt.datetime(2026, 12, 4, 23, 0, tzinfo=dt.timezone.utc).timestamp())  # Fri 18:00 EST
    payload_1d = _make_v8_1d_payload(
        "SOXL",
        closes=[40.0] * 10,
        volumes=[1_000_000] * 10,
        reg_price=40.0,
        prev_close=40.0,
        start_date=dt.date(2026, 11, 23),
        meta_extra={"postMarketPrice": 40.10, "postMarketTime": fri_post_ts},
    )
    ts_1m_1 = int(dt.datetime(2026, 12, 7, 2, 10, tzinfo=dt.timezone.utc).timestamp())  # Sun 21:10 EST
    ts_1m_2 = int(dt.datetime(2026, 12, 7, 2, 55, tzinfo=dt.timezone.utc).timestamp())  # Sun 21:55 EST
    payload_1m = _make_v8_1m_payload([41.0, 42.4], [12_000, 18_000], [ts_1m_1, ts_1m_2])

    def _mock_fetch(ticker, range_str="1mo", interval="1d", include_prepost=True, events="splits", timeout=8.0):
        return payload_1m if interval == "1m" else payload_1d

    with patch.object(flq, "_fetch_chart_json", side_effect=_mock_fetch):
        out = flq.build_live_quotes_payload(["SOXL"], max_workers=1)

    assert out["session"] == "OVERNIGHT"
    assert out["market_open"] is True
    assert out["trade_date"] == "2026-12-07"
    q = out["quotes"]["SOXL"]
    assert q["price"] == 42.4
    assert q["prev_close"] == 40.0
    assert q["chg_pct"] == 6.0
    assert q["volume"] == 30_000
    assert q["high"] == pytest.approx(42.4 * 1.01, rel=1e-2)
    assert q["ts"] == ts_1m_2


def test_split_jump_quarantines_unadjusted_etf_splits(monkeypatch):
    """Unadjusted >=2.95x / <=0.35x jumps or split-event mismatches set split_pending=True and zero chg_pct."""
    frozen_utc = dt.datetime(2026, 12, 7, 15, 0, tzinfo=dt.timezone.utc)  # Mon 10:00 EST
    monkeypatch.setattr(flq, "_utcnow", lambda: frozen_utc)

    # Case 1: 1:10 reverse split jump (+1000%) on IREX while IREN underlying is flat
    irex_1d = _make_v8_1d_payload(
        "IREX",
        closes=[1.35] * 10,
        volumes=[500_000] * 10,
        reg_price=15.11,
        prev_close=1.35,
        start_date=dt.date(2026, 11, 23),
    )
    iren_1d = _make_v8_1d_payload(
        "IREN",
        closes=[10.0] * 5,
        volumes=[1_000_000] * 5,
        reg_price=10.2,
        prev_close=10.0,
        start_date=dt.date(2026, 11, 30),
    )
    # Case 2: Split event recorded on forward split (factor 2.0, price drops 50%)
    split_ts = int(dt.datetime(2026, 12, 7, 14, 30, tzinfo=dt.timezone.utc).timestamp())
    fwd_1d = _make_v8_1d_payload(
        "TESTFWD",
        closes=[100.0] * 10,
        volumes=[500_000] * 10,
        reg_price=50.5,
        prev_close=100.0,
        start_date=dt.date(2026, 11, 23),
        splits={str(split_ts): {"date": split_ts, "numerator": 2, "denominator": 1}},
    )
    # Case 3: Genuine single-stock M&A / surge where underlying confirms >=1.45x move
    nvdl_1d = _make_v8_1d_payload(
        "NVDL",
        closes=[50.0] * 10,
        volumes=[500_000] * 10,
        reg_price=160.0,
        prev_close=50.0,
        start_date=dt.date(2026, 11, 23),
    )
    nvda_1d = _make_v8_1d_payload(
        "NVDA",
        closes=[100.0] * 5,
        volumes=[10_000_000] * 5,
        reg_price=210.0,
        prev_close=100.0,
        start_date=dt.date(2026, 11, 30),
    )

    mapping = {
        "IREX": irex_1d,
        "IREN": iren_1d,
        "TESTFWD": fwd_1d,
        "NVDL": nvdl_1d,
        "NVDA": nvda_1d,
    }

    with patch.object(flq, "_fetch_chart_json", side_effect=lambda sym, **kw: mapping.get(sym)):
        out = flq.build_live_quotes_payload(["IREX", "TESTFWD", "NVDL"], max_workers=2)

    assert out["quotes"]["IREX"]["split_pending"] is True
    assert out["quotes"]["IREX"]["chg_pct"] == 0.0
    assert out["quotes"]["IREX"]["price"] == 1.35

    assert out["quotes"]["TESTFWD"]["split_pending"] is True
    assert out["quotes"]["TESTFWD"]["chg_pct"] == 0.0
    assert out["quotes"]["TESTFWD"]["price"] == 100.0

    assert out["quotes"]["NVDL"]["split_pending"] is False
    assert out["quotes"]["NVDL"]["chg_pct"] == 220.0


def test_load_catalog_resilient_and_cli_atomic_write(tmp_path, monkeypatch):
    """Verify catalog mid-update resilience and CLI atomic output file creation."""
    missing = tmp_path / "missing_catalog.json"
    assert flq.load_catalog_tickers(missing, retries=2, delay_s=0.01) == []

    corrupt = tmp_path / "corrupt_catalog.json"
    corrupt.write_text("{partial write", encoding="utf-8")
    assert flq.load_catalog_tickers(corrupt, retries=2, delay_s=0.01) == []

    valid_cat = tmp_path / "catalog.json"
    valid_cat.write_text(
        json.dumps({"instruments": [{"ticker": "TQQQ"}, {"ticker": "SOXL"}, {"ticker": "TQQQ"}]}),
        encoding="utf-8",
    )
    assert flq.load_catalog_tickers(valid_cat) == ["TQQQ", "SOXL"]

    out_path = tmp_path / "live" / "etf_quotes.json"
    frozen_utc = dt.datetime(2026, 12, 7, 16, 0, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(flq, "_utcnow", lambda: frozen_utc)
    sample_1d = _make_v8_1d_payload("TQQQ", [74.0] * 5, [1_000_000] * 5, 75.0, 74.0, start_date=dt.date(2026, 11, 30))

    with (
        patch.object(flq, "_fetch_chart_json", return_value=sample_1d),
        patch.object(sys, "argv", ["fetch_live_quotes.py", "--catalog", str(valid_cat), "--output", str(out_path), "--limit", "1"]),
    ):
        rc = flq.main()

    assert rc == 0
    assert out_path.is_file()
    written = json.loads(out_path.read_text(encoding="utf-8"))
    assert written["universe_count"] == 1
    assert "TQQQ" in written["quotes"]


def test_premarket_with_live_price_ignores_stale_friday_volume_and_uses_1m_bars(monkeypatch):
    """During PRE_MARKET with preMarketPrice set, never leak prior-day regularMarketVolume."""
    # Mon 2026-12-07 06:30 EST -> 2026-12-07 11:30 UTC (PRE_MARKET)
    frozen_utc = dt.datetime(2026, 12, 7, 11, 30, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(flq, "_utcnow", lambda: frozen_utc)

    fri_reg_ts = int(dt.datetime(2026, 12, 4, 21, 0, tzinfo=dt.timezone.utc).timestamp())  # Fri 16:00 EST
    mon_pre_ts = int(dt.datetime(2026, 12, 7, 11, 28, tzinfo=dt.timezone.utc).timestamp())  # Mon 06:28 EST
    payload_1d = _make_v8_1d_payload(
        "BOIL",
        closes=[40.0] * 10,
        volumes=[2_000_000] * 10,
        reg_price=40.0,
        prev_close=40.0,
        reg_vol=9_500_000,
        reg_ts=fri_reg_ts,
        start_date=dt.date(2026, 11, 23),
        meta_extra={"preMarketPrice": 42.0, "preMarketTime": mon_pre_ts},
    )
    ts_1m_1 = int(dt.datetime(2026, 12, 7, 11, 0, tzinfo=dt.timezone.utc).timestamp())
    ts_1m_2 = int(dt.datetime(2026, 12, 7, 11, 25, tzinfo=dt.timezone.utc).timestamp())
    payload_1m = _make_v8_1m_payload([41.2, 41.8], [15_000, 22_000], [ts_1m_1, ts_1m_2])

    with patch.object(
        flq,
        "_fetch_chart_json",
        side_effect=lambda *a, **kw: payload_1m if kw.get("interval") == "1m" else payload_1d,
    ):
        out = flq.build_live_quotes_payload(["BOIL"], max_workers=1)

    assert out["session"] == "PRE_MARKET"
    assert out["trade_date"] == "2026-12-07"
    assert out["market_open"] is True
    q = out["quotes"]["BOIL"]
    assert q["price"] == 42.0  # fresher mon_pre_ts beats ts_1m_2 (11:28 > 11:25)
    assert q["chg_pct"] == 5.0
    assert q["volume"] == 37_000  # pre-market 1m sum, NOT Friday's 9.5M


def test_postmarket_and_break_and_weekend_session_transitions(monkeypatch):
    """Simulate full 23/5 lifecycle: POST_MARKET keeps today's volume, BREAK/WEEKEND close market."""
    # 1. Mon 17:30 EST -> POST_MARKET
    mon_post_utc = dt.datetime(2026, 12, 7, 22, 30, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(flq, "_utcnow", lambda: mon_post_utc)
    mon_reg_ts = int(dt.datetime(2026, 12, 7, 21, 0, tzinfo=dt.timezone.utc).timestamp())
    mon_post_ts = int(dt.datetime(2026, 12, 7, 22, 29, tzinfo=dt.timezone.utc).timestamp())
    payload_post = _make_v8_1d_payload(
        "SOXL",
        closes=[40.0] * 9 + [44.0],
        volumes=[5_000_000] * 10,
        reg_price=44.0,
        prev_close=40.0,
        reg_vol=12_000_000,
        reg_ts=mon_reg_ts,
        start_date=dt.date(2026, 11, 24),
        meta_extra={"postMarketPrice": 45.1, "postMarketTime": mon_post_ts},
    )
    with patch.object(flq, "_fetch_chart_json", return_value=payload_post):
        out_post = flq.build_live_quotes_payload(["SOXL"], max_workers=1)
    assert out_post["session"] == "POST_MARKET"
    assert out_post["market_open"] is True
    assert out_post["quotes"]["SOXL"]["price"] == 45.1
    assert out_post["quotes"]["SOXL"]["volume"] == 12_000_000

    # 2. Mon 20:30 EST -> MARKET_BREAK
    mon_break_utc = dt.datetime(2026, 12, 8, 1, 30, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(flq, "_utcnow", lambda: mon_break_utc)
    with patch.object(flq, "_fetch_chart_json", return_value=payload_post):
        out_break = flq.build_live_quotes_payload(["SOXL"], max_workers=1)
    assert out_break["session"] == "MARKET_BREAK"
    assert out_break["market_open"] is False

    # 3. Sat 12:00 EST -> WEEKEND
    sat_utc = dt.datetime(2026, 12, 12, 17, 0, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(flq, "_utcnow", lambda: sat_utc)
    with patch.object(flq, "_fetch_chart_json", return_value=payload_post):
        out_wknd = flq.build_live_quotes_payload(["SOXL"], max_workers=1)
    assert out_wknd["session"] == "WEEKEND"
    assert out_wknd["market_open"] is False
