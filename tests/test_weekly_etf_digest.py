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
    for r in d["focus"] + d["gainers"] + d["losers"]:      # swings bracket the week's return
        assert r["swing_up"] >= max(r["ret"], 0) - 1e-9 and r["swing_dn"] <= min(r["ret"], 0) + 1e-9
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


def test_refresh_aum_updates_reported_values_and_keeps_old_on_failure():
    from scripts.update_daily_flows import refresh_aum
    rows = [{"ticker": "AAA", "aum_m": 100.0}, {"ticker": "BBB", "aum_m": 50.0}, {"ticker": "CCC", "aum_m": 7.0}]
    vals = {"AAA": 128_604_784.0, "BBB": None}

    def fake(t):
        if t == "CCC":
            raise RuntimeError("network")
        return vals[t]
    assert refresh_aum(rows, fetch=fake, workers=2) == 1
    assert [r["aum_m"] for r in rows] == [128.6, 50.0, 7.0]


def test_week_swings_use_closes_in_order():
    from scripts.weekly_etf_digest import week_swings
    bars = [{"c": 10.0}, {"c": 15.0}, {"c": 9.0}, {"c": 12.0}]
    up, dn = week_swings(bars)
    assert round(up, 4) == 0.5 and round(dn, 4) == -0.4      # 10 -> 15, then 15 -> 9
    assert week_swings([{"c": 11.0}]) == (0.0, 0.0)
    up, dn = week_swings([{"c": 4.0}, {"c": 5.0}], prior_close=10.0)   # Monday gap down counts
    assert round(dn, 4) == -0.6 and round(up, 4) == 0.25
