"""PSE Edge price source for Philippine listings (Yahoo has no PSE data)."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import conviction.fetch_stock_details as details  # noqa: E402
from conviction import pse_edge  # noqa: E402


def test_parse_chart_data_sorts_dedupes_and_drops_bad_rows():
    rows = [
        {"CLOSE": 419.0, "CHART_DATE": "Dec 01, 2026 00:00:00"},
        {"CLOSE": 480.0, "CHART_DATE": "Dec 02, 2024 00:00:00"},
        {"CLOSE": 418.0, "CHART_DATE": "Dec 01, 2026 00:00:00"},   # duplicate date: last wins
        {"CLOSE": 0, "CHART_DATE": "Dec 03, 2024 00:00:00"},       # non-positive
        {"CLOSE": "x", "CHART_DATE": "Dec 04, 2024 00:00:00"},     # unparseable
        {"CLOSE": 1.0, "CHART_DATE": "not a date"},
    ]
    assert pse_edge.parse_chart_data(rows) == [["2024-12-02", 480.0], ["2026-12-01", 418.0]]
    assert pse_edge.parse_chart_data([]) is None


def test_parse_security_id_matches_symbol_then_selected():
    html = '<select name="security_id"><option value="12">MERP</option><option value="137" selected>MER</option></select>'
    assert pse_edge.parse_security_id(html, "MER") == "137"
    assert pse_edge.parse_security_id(html, "MERP") == "12"
    assert pse_edge.parse_security_id('<option value="9" selected>ZZZ</option>', "ABC") == "9"
    assert pse_edge.parse_security_id("", "MER") is None


def test_pse_symbols_route_to_pse_edge_not_yahoo(monkeypatch):
    calls = []
    monkeypatch.setattr(pse_edge, "fetch_history", lambda sym: calls.append(sym) or [["2026-12-01", 419.0]])
    monkeypatch.setattr(details, "_download_with_retry", lambda *a, **k: (_ for _ in ()).throw(AssertionError("yfinance called")))
    assert details._fetch_price_one("MER.PS") == [["2026-12-01", 419.0]]
    assert calls == ["MER.PS"]


def test_pse_outage_keeps_file_and_never_probes_otc(tmp_path, monkeypatch):
    monkeypatch.setattr(pse_edge, "fetch_history", lambda sym: None)
    monkeypatch.setattr(details, "_probe_yf_symbol", lambda *a, **k: (_ for _ in ()).throw(AssertionError("probed")))
    monkeypatch.setattr(details, "_fetch_description_one", lambda *a, **k: (None, None))
    monkeypatch.setattr(details, "DETAILS_DIR", tmp_path)
    existing = tmp_path / "MER.json"
    existing.write_text('{"ticker":"MER","prices":[["2026-11-30",400.0]],"currency":"PHP"}', encoding="utf-8")
    monkeypatch.setattr(details, "_load_leaderboard_tickers", lambda: {"MER": "Manila Electric Company"})
    monkeypatch.setattr(details, "_load_leaderboard_ranks", lambda: {})
    monkeypatch.setattr(details, "_load_ticker_metadata", lambda: {})
    monkeypatch.setattr(details, "_load_coverage_state", lambda: {"resolved": [], "pending": ["MER"], "unresolved": {}})
    monkeypatch.setattr(details, "_save_coverage_state", lambda s: None)
    monkeypatch.setattr(details, "_commit_coverage_state", lambda s, u: s)
    monkeypatch.setattr(details, "_load_symbol_map", lambda: {"MER": "MER.PS"})
    monkeypatch.setattr(details, "_save_symbol_map", lambda m: None)
    monkeypatch.setattr(details, "_load_desc_cache", lambda: {})
    monkeypatch.setattr(details, "_save_desc_cache", lambda c: None)
    monkeypatch.setattr(details, "_load_currency_cache", lambda: {})
    monkeypatch.setattr(details, "_save_currency_cache", lambda c: None)
    try:
        details.build_details(tickers_filter=["MER"])
    except SystemExit:
        pass
    assert '"prices":[["2026-11-30",400.0]]' in existing.read_text(encoding="utf-8")


def test_pse_currency_is_php():
    assert details.infer_currency_from_symbol("MER.PS") == "PHP"
    assert details.quote_currency_for("MER.PS", "PHP") == "PHP"
