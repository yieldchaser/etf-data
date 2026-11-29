"""Weekly ETF digest builds from committed data and its sections are internally consistent."""
from scripts.weekly_etf_digest import build_digest, render


def test_digest_builds_and_sections_are_consistent():
    d = build_digest()
    assert d["count"] >= 100
    assert d["up"] + d["down"] <= d["count"]
    assert {r["ticker"] for r in d["at_low"]} | {r["ticker"] for r in d["bounced"]} == {r["ticker"] for r in d["new_lows"]}
    assert all(r["off_wk_low"] <= 0.03 for r in d["at_low"])
    assert all(r["to_low"] <= 0.05 and not r["new_low"] for r in d["near_low"])
    rets = [r["ret"] for r in d["gainers"]]
    assert rets == sorted(rets, reverse=True)
    subject, text, html = render(d)
    assert "Weekly ETF digest" in subject and "<table" in html or "None this week" in html
