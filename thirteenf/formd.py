"""New hedge-fund launches from SEC Form D data sets (private offerings).

A pooled fund raising money files Form D within 15 days of its first sale; the offering table
says whether it is a hedge fund. New notices (not amendments) from the latest data sets form a
launch watchlist; once such a manager files 13Fs, Fund Scout can score it.

    python -m thirteenf.formd --sets 2
"""
from __future__ import annotations

import argparse
import io
import json
import re
import zipfile
from pathlib import Path

import pandas as pd

from . import edgar

LIST_PAGE = "https://www.sec.gov/data-research/sec-markets-data/form-d-data-sets"
OUT = Path(__file__).resolve().parent.parent / "data" / "13f" / "formd.json"


def _tsv(z: zipfile.ZipFile, stem: str) -> pd.DataFrame:
    name = next((n for n in z.namelist() if Path(n).stem.upper() == stem), None)
    if name is None:
        return pd.DataFrame()
    with z.open(name) as f:
        df = pd.read_csv(io.TextIOWrapper(f, encoding="latin-1"), sep="\t", dtype=str, quoting=3, on_bad_lines="skip")
    df.columns = [c.strip().upper() for c in df.columns]
    return df


def hedge_fund_launches(zip_path: Path) -> pd.DataFrame:
    with zipfile.ZipFile(zip_path) as z:
        sub, iss, off = _tsv(z, "FORMDSUBMISSION"), _tsv(z, "ISSUERS"), _tsv(z, "OFFERING")
    if sub.empty or off.empty:
        return pd.DataFrame()
    off = off[off.get("INVESTMENTFUNDTYPE", pd.Series(dtype=str)).fillna("").str.contains("Hedge", case=False)]
    sub = sub[sub["SUBMISSIONTYPE"].str.upper() == "D"]                       # first notices only
    iss = iss[iss.get("IS_PRIMARYISSUER_FLAG", pd.Series("YES", index=iss.index)).fillna("YES").str.upper().isin(["YES", "Y", "TRUE"])]
    df = off.merge(sub, on="ACCESSIONNUMBER").merge(iss, on="ACCESSIONNUMBER", how="left")
    num = lambda c: pd.to_numeric(df.get(c), errors="coerce")  # noqa: E731
    return pd.DataFrame({
        "name": df.get("ENTITYNAME", "").fillna("").str.strip(),
        "cik": df.get("CIK", "").fillna(""),
        "state": df.get("STATEORCOUNTRY", "").fillna(""),
        "filed": pd.to_datetime(df.get("FILING_DATE"), errors="coerce").dt.strftime("%Y-%m-%d"),
        "first_sale": pd.to_datetime(df.get("SALE_DATE", df.get("DATEOFFIRSTSALE")), errors="coerce").dt.strftime("%Y-%m-%d"),
        "sold": num("TOTALAMOUNTSOLD"), "offering": num("TOTALOFFERINGAMOUNT"),
        "acc": df["ACCESSIONNUMBER"],
    }).drop_duplicates("acc")


def run(n_sets: int = 2) -> dict:
    html = edgar.get(LIST_PAGE).text
    urls = sorted(set(re.findall(r'href="([^"]*_d\.zip)"', html)))[-n_sets:]
    frames = []
    for u in urls:
        full = u if u.startswith("http") else "https://www.sec.gov" + u
        z = edgar.download(full, Path("/tmp/13f_formd") / full.rsplit("/", 1)[-1])
        frames.append(hedge_fund_launches(z))
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if len(df):
        df = df.sort_values("filed", ascending=False)
    rows = [[r.name, r.cik, r.state, r.filed, r.first_sale, None if pd.isna(r.sold) else float(r.sold),
             None if pd.isna(r.offering) else float(r.offering)] for r in df.itertuples()] if len(df) else []
    out = {"sets": [u.rsplit("/", 1)[-1] for u in urls], "rows": rows}
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, separators=(",", ":")), encoding="utf-8")
    print(f"Form D: {len(rows)} new hedge-fund notices from {len(urls)} data sets")
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sets", type=int, default=2)
    run(ap.parse_args().sets)
