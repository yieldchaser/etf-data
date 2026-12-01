"""Fund Scout: eligibility, look-ahead-free copy returns, stats and tags on a synthetic universe."""
import numpy as np
import pandas as pd

from thirteenf import scout

PERIODS = [str(p.date()) for p in pd.date_range("2022-03-31", periods=12, freq="QE")]


def _universe(tmp_path):
    rows, filers = [], []
    for cik, names in [(1, ["GOOD", "GOOD2"]), (2, ["BAD", "BAD2"]), (3, ["IDX"] * 1)]:
        for q in PERIODS:
            for i, t in enumerate(names * 6):           # 12 lines, concentrated in 2 names
                rows.append({"cik": cik, "period": q, "cusip": f"{t}{i:04d}"[:9].ljust(9, "0"), "value_usd": 50e6, "book_value": 600e6})
            filers.append({"cik": cik, "period": q, "filed": str((pd.Timestamp(q) + pd.Timedelta(days=44)).date()), "manager": f"Mgr {cik}"})
    rows = pd.DataFrame(rows)
    cmap = {c: {"ticker": c[:4].rstrip("0").rstrip("2") if not c.startswith("GOOD2") else "GOOD2", "type": "Common Stock"} for c in rows["cusip"].unique()}
    for c in list(cmap):
        cmap[c]["ticker"] = "".join(ch for ch in c if ch.isalpha())
    idx = pd.date_range("2021-12-31", "2026-06-30", freq="ME")
    px = pd.DataFrame({"GOOD": np.linspace(10, 40, len(idx)), "GOODD": np.linspace(10, 40, len(idx)),
                       "BAD": np.linspace(40, 10, len(idx)), "BADD": np.linspace(40, 10, len(idx)),
                       "IDX": np.linspace(10, 12, len(idx)), "SPY": np.linspace(10, 12, len(idx)), "QQQ": np.linspace(10, 13, len(idx))}, index=idx)
    px.to_parquet(tmp_path / "px.parquet")
    return rows, pd.DataFrame(filers), cmap


def test_scout_ranks_skill_and_tags(tmp_path):
    rows, filers, cmap = _universe(tmp_path)
    out = scout.run(rows, filers, cmap, {}, {}, tmp_path / "px.parquet", network=False, top=10, picks_n=5)
    by = {r["cik"]: r for r in out["rows"]}
    assert out["eligible"] == 3 and set(by) == {1, 2, 3}
    assert by[1]["ex"] > 0 > by[2]["ex"] and by[1]["ir"] > by[2]["ir"]
    assert by[1]["copy"] is not None and by[1]["dd"] == 0.0 and by[2]["dd"] < -0.3
    assert out["rows"][0]["cik"] == 1


def test_copy_return_starts_after_filing():
    px = pd.DataFrame({"A": [10.0, 20.0, 40.0]}, index=pd.to_datetime(["2026-03-31", "2026-04-30", "2026-05-31"]))
    book = pd.Series({"A": 1.0})
    # a book reported for Q1 but filed in mid-May can only be copied from end-May
    assert scout.book_return(book, px, scout._month_end("2026-03-31"), scout._month_end("2026-05-31")) == 3.0
    assert scout.book_return(book, px, scout._month_end("2026-05-14"), scout._month_end("2026-05-31")) == 0.0
