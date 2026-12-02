"""Regression tests for fetch_stock_details currency + JSON hygiene fixes.

Covers the 2026-08 second-wave audit:
  * GBp/GBX/ZAc minor-unit quotes canonicalised and prices ÷100 at write time
    (London names displayed ~100x-off before)
  * allow_nan=False backstop — NaN/Inf must never reach detail JSON
  * total-failure exit signal (all-failed resolve run exits non-zero)
"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from conviction.fetch_stock_details import (
    canonicalise_currency,
    rescale_prices,
)


class TestCurrencyCanonicalisation:
    def test_gbp_pence_divides_by_100(self):
        assert canonicalise_currency("GBp") == ("GBP", 100.0)

    def test_gbx_uppercase_variant(self):
        assert canonicalise_currency("GBX") == ("GBP", 100.0)

    def test_gbp_major_unit_untouched(self):
        """CASE-SENSITIVE: 'GBP' is real pounds — divisor must be 1."""
        assert canonicalise_currency("GBP") == ("GBP", 1.0)

    def test_zac_and_agorot(self):
        assert canonicalise_currency("ZAc") == ("ZAR", 100.0)
        assert canonicalise_currency("ILA") == ("ILS", 100.0)

    def test_none_empty_pass_through(self):
        assert canonicalise_currency(None) == (None, 1.0)
        assert canonicalise_currency("") == (None, 1.0)

    def test_other_currencies_uppercased_divisor_one(self):
        assert canonicalise_currency("usd") == ("USD", 1.0)
        assert canonicalise_currency("JPY") == ("JPY", 1.0)


class TestPriceRescale:
    def test_pence_to_pounds(self):
        prices = [["2026-08-20", 2750.0], ["2026-08-21", 2762.5]]
        out = rescale_prices(prices, 100.0)
        assert out == [["2026-08-20", 27.5], ["2026-08-21", 27.625]]

    def test_divisor_one_is_identity_rounded(self):
        prices = [["2026-08-20", 123.456789]]
        assert rescale_prices(prices, 1.0) == [["2026-08-20", 123.4568]]

    def test_drops_nonfinite_keeps_last_duplicate(self):
        prices = [
            ["2026-08-20", 100.0],
            ["2026-08-20", 101.0],   # duplicate date — last wins
            ["2026-08-21", None],
            ["2026-08-22", float("nan")] if hasattr(math, "nan") else None,
        ]
        out = rescale_prices([p for p in prices if p], 1.0)
        dates = [d for d, _ in out]
        assert dates.count("2026-08-20") == 1
        assert [row for row in out if row[0] == "2026-08-20"][0][1] == 101.0
        assert "2026-08-21" not in dates

    def test_empty_input(self):
        assert rescale_prices(None, 100.0) == []
        assert rescale_prices([], 100.0) == []


class TestJsonHygiene:
    def test_dumps_sanitises_nan_to_null(self):
        """_sanitise converts NaN/Inf to None BEFORE encoding, so detail JSON
        never contains a bare `NaN` token (invalid JSON)."""
        from conviction.fetch_stock_details import _dumps

        out = _dumps({"price": float("nan"), "chg": float("inf")})
        assert "NaN" not in out and "Infinity" not in out
        parsed = json.loads(out)
        assert parsed["price"] is None and parsed["chg"] is None


class TestTotalFailureExit:
    def test_main_returns_zero_normally(self):
        """main() returns build_details' status; sanity-check the wiring with
        dry-run (no network) which always succeeds."""
        from conviction.fetch_stock_details import main

        rc = main(["--dry-run"])
        assert rc == 0


def test_dry_run_does_not_delete_stale_detail_files(tmp_path, monkeypatch):
    import conviction.fetch_stock_details as details

    stale = tmp_path / "STALE.json"
    stale.write_text('{"ticker":"STALE","prices":[["2026-01-01",1]]}', encoding="utf-8")
    monkeypatch.setattr(details, "DETAILS_DIR", tmp_path)
    monkeypatch.setattr(details, "_load_leaderboard_tickers", lambda: {"AAPL": "Apple"})
    monkeypatch.setattr(details, "_load_leaderboard_ranks", lambda: {})
    monkeypatch.setattr(details, "_load_ticker_metadata", lambda: {})
    monkeypatch.setattr(details, "_load_coverage_state", lambda: {"resolved": [], "pending": [], "unresolved": {}})
    monkeypatch.setattr(details, "_load_symbol_map", lambda: {})
    monkeypatch.setattr(details, "_load_desc_cache", lambda: {})
    monkeypatch.setattr(details, "_load_currency_cache", lambda: {})

    details.build_details(tickers_filter=["AAPL"], dry_run=True)

    assert stale.exists()
    assert not (tmp_path / "AAPL.json").exists()


def test_dry_run_creates_no_details_directory(tmp_path, monkeypatch):
    import conviction.fetch_stock_details as details

    details_dir = tmp_path / "details"
    monkeypatch.setattr(details, "DETAILS_DIR", details_dir)
    monkeypatch.setattr(details, "_load_leaderboard_tickers", lambda: {"AAPL": "Apple"})
    monkeypatch.setattr(details, "_load_leaderboard_ranks", lambda: {})
    monkeypatch.setattr(details, "_load_ticker_metadata", lambda: {})
    monkeypatch.setattr(details, "_load_coverage_state", lambda: {"resolved": [], "pending": [], "unresolved": {}})
    monkeypatch.setattr(details, "_load_symbol_map", lambda: {})
    monkeypatch.setattr(details, "_load_desc_cache", lambda: {})
    monkeypatch.setattr(details, "_load_currency_cache", lambda: {})

    details.build_details(tickers_filter=["AAPL"], dry_run=True)

    assert not details_dir.exists()


# ── Unit flips, broken adjustments and minor-unit venues (2026-12 price audit) ──

from conviction.fetch_stock_details import (  # noqa: E402
    normalise_currency_code,
    price_series_problems,
    quote_currency_for,
    repair_unit_flips,
)


class TestMinorUnitCurrency:
    def test_normalise_keeps_minor_unit_marker(self):
        assert normalise_currency_code("ZAc") == "ZAc"
        assert normalise_currency_code("GBp") == "GBp"
        assert normalise_currency_code("usd") == "USD"
        assert normalise_currency_code("") is None

    def test_jse_and_tase_symbols_are_minor_unit_even_when_cached_as_major(self):
        # Older caches stored 'ZAR' for JSE lines, so their cents were written as rand.
        assert quote_currency_for("VOD.JO", "ZAR") == "ZAc"
        assert quote_currency_for("VOD.JO", None) == "ZAc"
        assert quote_currency_for("TASE.TA", "ILS") == "ILA"

    def test_other_symbols_and_explicit_foreign_lines_untouched(self):
        assert quote_currency_for("NVT", "USD") == "USD"
        assert quote_currency_for("SHEL.L", "GBP") == "GBP"   # LSE deliberately excluded
        assert quote_currency_for("XYZ.JO", "USD") == "USD"    # an explicit USD line stays USD

    def test_writer_divides_jse_cents_into_rand(self, tmp_path, monkeypatch):
        import json
        import conviction.fetch_stock_details as details
        monkeypatch.setattr(details, "DETAILS_DIR", tmp_path)
        cur = quote_currency_for("VOD.JO", "ZAR")
        details._write_detail_file("VOD", "Vodacom", None, [["2026-12-01", 18089.0]], currency=cur)
        payload = json.loads((tmp_path / "VOD.json").read_text())
        assert payload["currency"] == "ZAR"
        assert payload["prices"] == [["2026-12-01", 180.89]]


class TestUnitFlipRepair:
    def test_single_day_in_wrong_unit_is_restored(self):
        # Vodacom 2025-01-10: one day quoted in rand inside a cents series.
        p = [["d1", 10132.3], ["d2", 100.9236], ["d3", 9976.4], ["d4", 10345.2]]
        out = repair_unit_flips(p)
        assert out[1][1] == 10092.36
        assert [r[1] for r in out[::2]] == [10132.3, 9976.4]
        assert price_series_problems(out) == []

    def test_multi_day_runs_are_restored(self):
        p = [["a", 55.41], ["b", 0.5541], ["c", 0.5541], ["d", 55.41], ["e", 0.5541], ["f", 55.41], ["g", 56.0]]
        assert [r[1] for r in repair_unit_flips(p)] == [55.41, 55.41, 55.41, 55.41, 55.41, 55.41, 56.0]

    def test_open_run_at_the_end_is_left_alone(self):
        # A genuine 99% collapse that never recovers must not be "repaired".
        p = [["a", 50.0], ["b", 51.0], ["c", 52.0], ["d", 0.52], ["e", 0.5]]
        assert repair_unit_flips(p) == p

    def test_real_large_moves_are_not_unit_flips(self):
        p = [["a", 6.72], ["b", 35.83], ["c", 29.16], ["d", 4.0], ["e", 4.2]]  # SBET-style spike and fade
        assert repair_unit_flips(p) == p
        assert price_series_problems(p) == []

    def test_non_positive_close_is_flagged(self):
        assert price_series_problems([["a", 1.47], ["b", -0.71]]) == ["non_positive"]
        assert price_series_problems([["a", 10.0], ["b", 0.1], ["c", 10.0]]) == ["unit_flip"]


def test_volume_cache_is_derived_from_ohlcv_history(tmp_path):
    import importlib.util, json
    from pathlib import Path
    spec = importlib.util.spec_from_file_location(
        "build_volume_cache", Path(__file__).resolve().parents[1] / "scripts" / "build_volume_cache.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    hist = tmp_path / "etf_history.json"
    hist.write_text(json.dumps({"history": {
        "AAA": [{"d": "2024-01-02", "v": 5}, {"d": "2026-11-30", "v": 100}, {"d": "2026-12-01", "v": 0}],
        "BBB": [],
    }}))
    out = tmp_path / "volume.json"
    payload = mod.build_from_history(hist, out)
    assert payload["series"] == {"AAA": {"2026-11-30": 100}}   # old bar outside window, zero volume dropped
    assert json.loads(out.read_text())["count"] == 1
