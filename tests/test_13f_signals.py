"""13F signals and JSON build on a small synthetic universe."""
import json

import pandas as pd

from thirteenf import build, signals

Q = ["2026-03-31", "2026-06-30", "2026-09-30"]


def _pos(cik, q, cusip, value, shares, call=0.0, put=0.0):
    return {"cik": cik, "period": q, "filed": q[:4] + "-11-14", "cusip": cusip, "issuer": cusip, "title": "COM",
            "long_value": value, "long_shares": shares, "call_value": call, "call_shares": 0.0,
            "put_value": put, "put_shares": 0.0, "prn_value": 0.0}


def _universe():
    rows = []
    # fund 1 (tech): holds AAA all along, opens BBB in Q2, adds BBB in Q3
    rows += [_pos(1, Q[0], "AAA000001", 100, 10), _pos(1, Q[1], "AAA000001", 100, 10), _pos(1, Q[2], "AAA000001", 100, 10)]
    rows += [_pos(1, Q[1], "BBB000001", 50, 5), _pos(1, Q[2], "BBB000001", 120, 12)]
    # fund 2 (value): holds BBB; exits CCC in Q3; holds DDD calls
    rows += [_pos(2, q, "BBB000001", 80, 8) for q in Q]
    rows += [_pos(2, Q[0], "CCC000001", 60, 6), _pos(2, Q[1], "CCC000001", 60, 6)]
    rows += [_pos(2, Q[2], "DDD000001", 0, 0, call=500)]
    # fund 3 (tech): buys BBB in Q3
    rows += [_pos(3, Q[0], "AAA000001", 10, 1), _pos(3, Q[1], "AAA000001", 10, 1), _pos(3, Q[2], "AAA000001", 10, 1),
             _pos(3, Q[2], "BBB000001", 40, 4)]
    return pd.DataFrame(rows)


def test_consensus_counts_score_and_options():
    pos = _universe()
    from thirteenf.normalize import fund_books
    books = fund_books(pos)
    kp = signals.add_weights(signals.keyed_positions(pos, {}), books)
    acts = signals.fund_actions(kp)
    c = signals.consensus(kp, acts, {1, 2, 3}, Q[2]).set_index("key")
    b = c.loc["BBB000001"]
    assert (b.holders, b.new, b.added, b.held) == (3, 1, 1, 1)
    assert c.loc["CCC000001", "exited"] == 1 and c.loc["CCC000001", "holders"] == 0
    assert c.loc["DDD000001", "call_value"] == 500 and c.loc["DDD000001", "holders"] == 0   # options never count as holders
    assert c["score"].idxmax() == "BBB000001"
    assert 0 <= c["score"].min() and c["score"].max() <= 100
    # weights use the long book only (fund 2's DDD calls do not dilute BBB)
    w = kp[(kp["cik"] == 2) & (kp["period"] == Q[2]) & (kp["key"] == "BBB000001")]["weight"].iloc[0]
    assert w == 1.0


def test_fund_metrics_copyability_overlap_and_steady():
    pos = _universe()
    from thirteenf.normalize import fund_books
    books = fund_books(pos)
    kp = signals.add_weights(signals.keyed_positions(pos, {}), books)
    acts = signals.fund_actions(kp)
    m = signals.fund_metrics(kp, books, acts).set_index(["cik", "period"])
    assert m.loc[(1, Q[2]), "positions"] == 2 and abs(m.loc[(1, Q[2]), "top10"] - 1.0) < 1e-9
    assert m.loc[(2, Q[2]), "options_share"] > 0.8
    assert signals.copyability(kp, acts, horizon=1)[1] == 1.0
    ov = signals.overlap(kp, Q[2], [1, 3])
    assert ov.loc[1, 1] == 1.0 and 0 < ov.loc[1, 3] < 1
    rh = pd.DataFrame({"a": [9, 7, 5, 3, 1], "b": [1, 3, 5, 7, 9], "c": [5, 1, 9, 2, 8]}, index=list("pqrst")).T
    rising, falling = signals.steady(rh, list("pqrst"))
    assert rising == ["a"] and falling == ["b"]


def test_build_writes_page_data(tmp_path, monkeypatch):
    pos = _universe()
    data, out = tmp_path / "data", tmp_path / "out"
    data.mkdir()
    pos.to_parquet(data / "positions.parquet")
    from thirteenf.normalize import fund_books
    fund_books(pos).to_parquet(data / "books.parquet")
    (data / "resolution.json").write_text(json.dumps([
        {"id": "coatue", "name": "Coatue", "group": "tech", "cik": 1, "status": "resolved"},
        {"id": "berkshire", "name": "Berkshire", "group": "value", "cik": 2, "status": "pinned"},
        {"id": "whale-rock", "name": "Whale Rock", "group": "tech", "cik": 3, "status": "resolved"}]))
    (data / "cusip_map.json").write_text(json.dumps({"BBB000001": {"ticker": "BBB", "name": "BEE CORP", "type": "Common Stock"}}))
    monkeypatch.setattr(build, "DATA", data)
    monkeypatch.setattr(build, "OUT", out)
    meta = build.build(network=False)
    assert meta["periods"] == Q and meta["default"] == Q[2]
    assert meta["filing"][Q[2]] == {"filed": 3, "expected": 3, "due": "2026-11-16"}
    cons = json.loads((out / "consensus_all.json").read_text())
    top = cons["rows"][Q[2]][0]
    assert top[0] == "BBB000" and top[1] == 3                # common stock merged to its issuer key
    funds = {f["id"]: f for f in json.loads((out / "funds.json").read_text())}
    assert funds["coatue"]["latest"]["positions"] == 2
    sec = json.loads((out / "securities.json").read_text())
    assert sec["BBB000"][0] == "BBB"
    assert len(sec["BBB000"]) == 5 and sec["BBB000"][4] in (0, 1)     # [4] = has an ETF conviction page
    for f in out.rglob("*.json"):                     # strict JSON: browsers reject NaN / Infinity
        json.loads(f.read_text(), parse_constant=lambda c: (_ for _ in ()).throw(ValueError(f"{f.name}: {c}")))
    fund = json.loads((out / "funds/berkshire.json").read_text())
    assert any(h[5] == "EXIT" for h in fund["quarters"][-1]["h"])


def test_factor_tilts_and_sectors():
    from thirteenf import factors
    prox = pd.DataFrame({"ETF_Ticker": ["IWB"] * 4 + ["MTUM", "VLUE"], "t": ["AAA", "BBB", "CCC", "DDD", "AAA", "DDD"],
                         "weight": [0.25] * 4 + [1.0, 1.0], "asof": ["2026-09-01"] * 6})
    book = pd.Series({"AAA": 0.6, "BBB": 0.4})
    t = factors.tilts(book, prox, "2026-09-30")
    assert t["MTUM"] == 2.4 and t["VLUE"] == 0.0     # 60% in momentum names vs 25% for the market
    assert factors.sector_weights(book, {"AAA": "Technology"}) == [["Technology", 0.6], ["Not classified", 0.4]]
    # weight outside the Russell 1000 does not dilute the tilt
    diluted = pd.Series({"AAA": 0.3, "BBB": 0.2, "FOREIGN": 0.5})
    assert factors.tilts(diluted, prox, "2026-09-30")["MTUM"] == 2.4


def test_option_classification_and_market_series():
    from thirteenf import options
    kp = pd.DataFrame([
        {"cik": 1, "period": Q[2], "key": "SPY", "long_value": 0, "call_value": 0, "put_value": 300},   # index hedge
        {"cik": 1, "period": Q[2], "key": "AAA", "long_value": 500, "call_value": 0, "put_value": 100}, # protective put
        {"cik": 1, "period": Q[2], "key": "BBB", "long_value": 0, "call_value": 0, "put_value": 50},     # bearish put
        {"cik": 2, "period": Q[2], "key": "AAA", "long_value": 200, "call_value": 40, "put_value": 0},  # call overlay
        {"cik": 2, "period": Q[2], "key": "CCC", "long_value": 0, "call_value": 80, "put_value": 0},    # bullish call
    ])
    o = options.classify(kp, {"SPY": True}).set_index(["cik", "key", "kind"])["notional"]
    assert o[(1, "SPY", "index_hedge")] == 300 and o[(1, "AAA", "protective_put")] == 100
    assert o[(1, "BBB", "bearish_put")] == 50 and o[(2, "AAA", "call_overlay")] == 40 and o[(2, "CCC", "bullish_call")] == 80
    books = pd.DataFrame([{"cik": 1, "period": Q[2], "long_value": 1000.0}, {"cik": 2, "period": Q[2], "long_value": 1000.0}])
    m = options.market_series(options.classify(kp, {"SPY": True}), books, {1, 2}, Q)
    assert m["periods"] == [Q[2]] and m["hedge_ratio"] == [0.15] and m["dir_pc"] == [0.625] and m["funds_hedging"] == [1]
    v = options.stock_views(options.classify(kp, {"SPY": True}), {1, 2}, Q[2])
    assert v["bearish"][0][0] == "BBB" and v["bullish"][0][0] == "CCC"


def test_net_lists_rank_every_security_and_splits_adjust_price(tmp_path, monkeypatch):
    """Net sellers come from the whole quarter (not just the top rows by score); a later split
    puts the quarter-end price on today's share basis."""
    pos = _universe()
    data, out = tmp_path / "data", tmp_path / "out"
    data.mkdir()
    pos.to_parquet(data / "positions.parquet")
    from thirteenf.normalize import fund_books
    fund_books(pos).to_parquet(data / "books.parquet")
    (data / "resolution.json").write_text(json.dumps([
        {"id": "a", "name": "A", "group": "tech", "cik": 1, "status": "resolved"},
        {"id": "b", "name": "B", "group": "value", "cik": 2, "status": "pinned"},
        {"id": "c", "name": "C", "group": "tech", "cik": 3, "status": "resolved"}]))
    (data / "cusip_map.json").write_text(json.dumps({"BBB000001": {"ticker": "BBB", "name": "BEE", "type": "Common Stock"}}))
    (data / "splits_recent.json").write_text(json.dumps({"BBB": [["2026-11-20", 8.0]]}))
    monkeypatch.setattr(build, "DATA", data)
    monkeypatch.setattr(build, "OUT", out)
    monkeypatch.setattr(build, "CONSENSUS_ROWS", 1)          # top rows hold only the best score
    build.build(network=False)
    cons = json.loads((out / "consensus_all.json").read_text())
    net = cons["net"][Q[2]]
    assert [r[0] for r in net["sell"]] == ["CCC000001"]        # an exit, even though it is not in the top rows
    assert net["sell"][0][3] + net["sell"][0][4] - net["sell"][0][5] - net["sell"][0][6] == -1
    assert net["buy"][0][0] == "BBB000"
    bbb = next(r for r in cons["rows"][Q[2]] if r[0] == "BBB000")
    assert abs(bbb[17] - 10 / 8) < 1e-6                       # $10 reported, 8:1 split after the quarter


def test_split_after_and_sector_names():
    from thirteenf import factors
    assert build.split_after([["2026-06-10", 4.0], ["2026-11-20", 8.0]], "2026-06-30") == 8.0
    assert build.split_after([], "2026-06-30") == 1.0
    assert factors.norm_sector("Technology") == "Information Technology"
    assert factors.norm_sector("Consumer Cyclical") == "Consumer Discretionary"
    assert factors.norm_sector("Financial Services") == "Financials"
    assert factors.norm_sector("-") == ""


def test_option_lists_flag_etfs():
    from thirteenf import options
    kp = pd.DataFrame([
        {"cik": 1, "period": Q[2], "key": "QQQ", "long_value": 0, "call_value": 900, "put_value": 0},
        {"cik": 1, "period": Q[2], "key": "AAA", "long_value": 0, "call_value": 50, "put_value": 0},
        {"cik": 2, "period": Q[2], "key": "BBB", "long_value": 0, "call_value": 40, "put_value": 0}])
    flags = {"QQQ": True}
    v = options.stock_views(options.classify(kp, flags), {1, 2}, Q[2], n=1, is_fund=flags)
    assert [x[0] for x in v["bullish"]] == ["QQQ", "AAA"] and v["bullish"][0][3] == 1 and v["bullish"][1][3] == 0
