"""steady_trends(): steady rank trend over the window AND a share price moving the same way."""
import pandas as pd

from conviction.history import steady_trends

DAYS = pd.bdate_range("2026-06-01", "2026-11-27")   # ~6 months of daily boards


def _boards(paths: dict[str, callable]) -> dict:
    """paths: ticker -> f(i, n) giving that day's rank (None = not on the board)."""
    n = len(DAYS)
    out = {}
    for i, d in enumerate(DAYS):
        rows = []
        for t, f in paths.items():
            r = f(i, n)
            if r is not None:
                rows.append({"ticker": t, "company": t + " Inc", "leaderboard_rank": r,
                             "etf_count": 4, "final_score": 100.0 - r / 10})
        out[d] = pd.DataFrame(rows)
    return out


def _prices(start: float, end: float, mid: float | None = None):
    mid = (start + end) / 2 if mid is None else mid
    n = len(DAYS)
    out = []
    for i, d in enumerate(DAYS):
        x = i / (n - 1)
        p = start + (mid - start) * (x / 0.5) if x <= 0.5 else mid + (end - mid) * ((x - 0.5) / 0.5)
        out.append([d.strftime("%Y-%m-%d"), round(p, 4)])
    return out


def _lin(a, b):
    return lambda i, n: round(a + (b - a) * i / (n - 1))


def test_steady_rules():
    boards = _boards({
        "UPUP": _lin(200, 40),                          # steady climb, price up      -> rising
        "UPDN": _lin(200, 40),                          # steady climb, price down    -> out
        "JUMP": lambda i, n: 200 if i < n - 5 else 40,  # one late jump, not steady   -> out
        "SLIDE": _lin(1, 13),                           # former #1 sliding, price dn -> falling
        "NOPX": _lin(200, 40),                          # no price data               -> out
        "DEEP": _lin(900, 400),                         # steady but outside top 300  -> out
        "DEEPF": _lin(400, 900),                        # was never in the top 300    -> out
    })
    px = {"UPUP": _prices(10, 20), "UPDN": _prices(20, 10), "JUMP": _prices(10, 20),
          "SLIDE": _prices(100, 60), "DEEP": _prices(10, 20), "DEEPF": _prices(20, 10)}
    out = steady_trends(boards, lambda t: px.get(t), windows=(180, 90))
    w = out["windows"]["180"]
    assert [r["ticker"] for r in w["rising"]] == ["UPUP"]
    assert [r["ticker"] for r in w["falling"]] == ["SLIDE"]
    up = w["rising"][0]
    assert up["rank_now"] == 40 and up["rank_then"] > up["rank_now"] and len(up["path"]) == 6
    assert up["path"] == sorted(up["path"], reverse=True)
    assert round(up["price_ret"], 2) == 1.0 and up["price_ret_recent"] > 0
    assert w["falling"][0]["path"] == sorted(w["falling"][0]["path"])
    assert w["falling"][0]["price_ret"] < 0 and w["counts"] == {"rising": 1, "falling": 1}
    assert out["windows"]["90"]["since"] > w["since"]


def test_price_must_still_be_moving_recently():
    boards = _boards({"FADE": _lin(200, 40)})
    # up over the window but down over its second half -> not "still rising"
    out = steady_trends(boards, lambda t: _prices(10, 14, mid=20), windows=(180,))
    assert out["windows"]["180"]["rising"] == []


def test_too_little_history_is_empty():
    boards = dict(list(_boards({"A": _lin(100, 10)}).items())[:5])
    out = steady_trends(boards, lambda t: _prices(1, 2), windows=(90,))
    assert out["windows"]["90"] == {"since": None, "counts": {"rising": 0, "falling": 0}, "rising": [], "falling": []}


def test_one_cliff_with_small_wiggles_is_not_steady():
    # 1000 -> 150 in one step, then small gains: 4/5 steps improve but one step is most of the move
    path = [1000, 150, 140, 130, 120, 110]
    boards = _boards({"CLIFF": lambda i, n: path[min(5, i * 6 // n)]})
    out = steady_trends(boards, lambda t: _prices(10, 20), windows=(180,))
    assert out["windows"]["180"]["rising"] == []


def test_top_of_board_slide_counts_and_zigzag_does_not():
    slide = [5, 9, 10, 12, 12, 12]              # MU-like: #5 -> #12, flat at the end, price falling
    zig = [200, 120, 180, 90, 150, 60]          # two steps against the trend
    boards = _boards({"SLIDE5": lambda i, n: slide[min(5, i * 6 // n)],
                      "ZIG": lambda i, n: zig[min(5, i * 6 // n)]})
    px = {"SLIDE5": _prices(100, 60), "ZIG": _prices(10, 20)}
    out = steady_trends(boards, lambda t: px.get(t), windows=(180,))["windows"]["180"]
    assert [r["ticker"] for r in out["falling"]] == ["SLIDE5"]
    assert out["rising"] == []


def test_all_ranks_view_needs_two_funds():
    boards = _boards({"DEEP": _lin(3000, 700)})
    for d, lb in boards.items():
        lb["etf_count"] = 1
    px = lambda t: _prices(10, 20)
    capped = steady_trends(boards, px, windows=(180,))["windows"]["180"]["rising"]
    deep1 = steady_trends(boards, px, windows=(180,), rank_max=10**9)["windows"]["180"]["rising"]
    deep2 = steady_trends(boards, px, windows=(180,), rank_max=10**9, min_funds=2)["windows"]["180"]["rising"]
    assert capped == [] and [r["ticker"] for r in deep1] == ["DEEP"] and deep2 == []
