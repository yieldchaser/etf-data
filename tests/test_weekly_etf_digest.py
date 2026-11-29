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


def test_fund_labels_show_direction_and_drop_editorial_tags():
    from scripts.weekly_etf_digest import fund_label
    assert fund_label("Semiconductors", "+3x") == "Long 3x Semiconductors"
    assert fund_label("Semiconductors (Cycle Downturn)", "-3x") == "Short 3x Semiconductors"
    assert fund_label("NVIDIA (NVDA)", "+2x") == "Long 2x NVIDIA (NVDA)"
    assert fund_label("Bitcoin (Spot)", "1x") == "Bitcoin (Spot)"
    assert fund_label("NVIDIA", "-1.25x") == "Short 1.25x NVIDIA"


def test_key_etfs_lead_with_soxl_and_soxs():
    d = build_digest()
    assert [r["ticker"] for r in d["focus"][:2]] == ["SOXL", "SOXS"]
    assert all(r["lev"].replace("+", "").lower() != "1x" for r in d["focus"])
