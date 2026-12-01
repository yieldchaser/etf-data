"""Quarter-over-quarter actions per (fund, security): NEW / ADD / TRIM / EXIT / HOLD.

Share counts are split-adjusted: when a split took effect between two report dates the
previous count is scaled by the split ratio, so NVDA's 10-for-1 shows as HOLD, not ADD.
"""
from __future__ import annotations

import pandas as pd

ADD_TRIM = 0.10                 # +-10% share change separates ADD/TRIM from HOLD
CHANGE_CAP = 10.0               # display cap (+1000%): changes off tiny bases are not informative


def split_factor(splits: list[tuple[str, float]] | None, start: str, end: str) -> float:
    """Product of split ratios effective in (start, end]."""
    f = 1.0
    for d, ratio in splits or []:
        if start < d <= end and ratio and ratio > 0:
            f *= ratio
    return f


def classify(prev_shares: float, cur_shares: float, factor: float = 1.0) -> tuple[str, float | None]:
    """Action and split-adjusted share change (None for NEW / EXIT)."""
    prev = (prev_shares or 0.0) * factor
    cur = cur_shares or 0.0
    if prev <= 0 and cur > 0:
        return "NEW", None
    if prev > 0 and cur <= 0:
        return "EXIT", None
    if prev <= 0 and cur <= 0:
        return "", None
    chg = cur / prev - 1
    if chg >= ADD_TRIM:
        return "ADD", min(chg, CHANGE_CAP)
    if chg <= -ADD_TRIM:
        return "TRIM", chg
    return "HOLD", chg


def actions(pos: pd.DataFrame, periods_by_cik: dict[int, list[str]],
            ticker_of: dict[str, str] | None = None,
            splits: dict[str, list[tuple[str, float]]] | None = None) -> pd.DataFrame:
    """Long-book actions for every fund between each of its consecutive filed periods.

    `pos` needs cik, period, key, long_shares, long_value, weight. `key` is the security key
    (issuer-merged CUSIP). An EXIT is only recorded when the fund filed the later period.
    """
    out = []
    ticker_of = ticker_of or {}
    by = {k: g.set_index("key") for k, g in pos.groupby(["cik", "period"])}
    for cik, periods in periods_by_cik.items():
        periods = sorted(periods)
        for prev_p, cur_p in zip(periods, periods[1:]):
            a = by.get((cik, prev_p))
            b = by.get((cik, cur_p))
            if b is None:
                continue
            a = a if a is not None else pd.DataFrame(columns=b.columns)
            keys = set(a.index[a["long_shares"] > 0]) | set(b.index[b["long_shares"] > 0])
            for k in keys:
                ps = float(a["long_shares"].get(k, 0.0) or 0.0)
                cs = float(b["long_shares"].get(k, 0.0) or 0.0)
                f = split_factor((splits or {}).get(ticker_of.get(k, ""), []), prev_p, cur_p)
                act, chg = classify(ps, cs, f)
                if not act:
                    continue
                out.append({"cik": cik, "period": cur_p, "prev_period": prev_p, "key": k, "action": act,
                            "share_chg": chg,
                            "weight": float(b["weight"].get(k, 0.0) or 0.0),
                            "prev_weight": float(a["weight"].get(k, 0.0) or 0.0) if len(a) else 0.0})
    return pd.DataFrame(out, columns=["cik", "period", "prev_period", "key", "action", "share_chg",
                                      "weight", "prev_weight"])
