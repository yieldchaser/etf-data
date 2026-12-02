"""13F core: units switch, amendments, totals check, options kept apart, splits, share classes, resolution."""
import io
import zipfile

import pandas as pd
import pytest

from thirteenf import changes, normalize, parse, resolve, securities

COVER = """<edgarSubmission xmlns="http://www.sec.gov/edgar/thirteenffiler"><formData><coverPage>
<reportCalendarOrQuarter>{period}</reportCalendarOrQuarter><isAmendment>{amend}</isAmendment>
<amendmentInfo><amendmentType>{atype}</amendmentType></amendmentInfo>
<filingManager><name>SITUATIONAL AWARENESS LP</name></filingManager></coverPage>
<summaryPage><tableEntryTotal>{n}</tableEntryTotal><tableValueTotal>{total}</tableValueTotal></summaryPage>
</formData></edgarSubmission>"""

INFO = """<informationTable xmlns="http://www.sec.gov/edgar/document/thirteenf/informationtable">
<infoTable><nameOfIssuer>BITDEER TECHNOLOGIES GROUP</nameOfIssuer><titleOfClass>CL A ORD SHS</titleOfClass>
<cusip>G11448100</cusip><value>{v1}</value><shrsOrPrnAmt><sshPrnamt>1934618</sshPrnamt><sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt>
<investmentDiscretion>SOLE</investmentDiscretion></infoTable>
<infoTable><nameOfIssuer>BLOOM ENERGY CORP</nameOfIssuer><titleOfClass>COM CL A</titleOfClass>
<cusip>093712107</cusip><value>{v2}</value><shrsOrPrnAmt><sshPrnamt>180000</sshPrnamt><sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt>
<putCall>Call</putCall><investmentDiscretion>SOLE</investmentDiscretion></infoTable>
<infoTable><nameOfIssuer>CORE SCIENTIFIC</nameOfIssuer><titleOfClass>NOTE 3.000%</titleOfClass>
<cusip>21874AAA1</cusip><value>{v3}</value><shrsOrPrnAmt><sshPrnamt>5000000</sshPrnamt><sshPrnamtType>PRN</sshPrnamtType></shrsOrPrnAmt>
<investmentDiscretion>SOLE</investmentDiscretion></infoTable>
</informationTable>"""


def _xml(filed, v=(20294143, 49856400, 5000000), total=None, period="09-30-2026", amend="N", atype=""):
    total = sum(v) if total is None else total
    return (COVER.format(period=period, amend=amend, atype=atype, n=3, total=total).encode(),
            INFO.format(v1=v[0], v2=v[1], v3=v[2]).encode())


def test_xml_filing_dollars_options_and_debt():
    cover, info = _xml("2026-11-16")
    filing, rows = parse.xml_filing(2045724, "0000935836-26-000610", "2026-11-16", "13F-HR", cover, info)
    assert filing["period"] == "2026-09-30" and filing["amend_type"] == ""
    assert rows.set_index("cusip").loc["093712107", "put_call"] == "CALL"
    pos = normalize.positions(rows, pd.DataFrame([filing]))
    p = pos.set_index("cusip")
    assert p.loc["G11448100", "long_value"] == 20294143
    assert p.loc["093712107", "long_value"] == 0 and p.loc["093712107", "call_value"] == 49856400
    assert p.loc["21874AAA1", "long_value"] == 0 and p.loc["21874AAA1", "prn_value"] == 5000000
    books = normalize.fund_books(pos).iloc[0]
    assert books["long_value"] == 20294143 and books["n_long"] == 1


def test_values_before_2023_are_thousands():
    cover, info = _xml("2022-11-14", v=(20294, 49856, 5000))
    filing, rows = parse.xml_filing(1, "acc-1", "2022-11-14", "13F-HR", cover, info)
    assert rows["value_usd"].sum() == (20294 + 49856 + 5000) * 1000
    assert filing["value_total_usd"] == (20294 + 49856 + 5000) * 1000


def test_totals_mismatch_fails_loudly():
    cover, info = _xml("2026-11-16", total=999)
    with pytest.raises(parse.TotalsMismatch):
        parse.xml_filing(1, "acc-2", "2026-11-16", "13F-HR", cover, info)


def test_amendments_restatement_replaces_new_holdings_adds():
    f = pd.DataFrame([
        {"accession": "a", "cik": 1, "period": "2023-09-30", "filed": "2023-11-14", "amend_type": ""},
        {"accession": "b", "cik": 1, "period": "2023-09-30", "filed": "2023-11-16", "amend_type": "RESTATEMENT"},
        {"accession": "c", "cik": 1, "period": "2023-09-30", "filed": "2024-05-15", "amend_type": "NEW HOLDINGS"},
        {"accession": "d", "cik": 1, "period": "2023-09-30", "filed": "2023-11-15", "amend_type": "NEW HOLDINGS"},
    ])
    eff = parse.effective_filings(f).set_index("accession")["role"].to_dict()
    assert eff == {"b": "base", "c": "add"}       # 'a' restated away, 'd' predates the restatement


def test_split_adjusted_actions_and_display_cap():
    assert changes.classify(100, 1000, changes.split_factor([("2024-06-10", 10.0)], "2024-03-31", "2024-06-30")) == ("HOLD", 0.0)
    assert changes.classify(100, 1000) == ("ADD", 9.0)
    assert changes.classify(1, 100000)[1] == changes.CHANGE_CAP
    assert changes.classify(0, 5)[0] == "NEW" and changes.classify(5, 0)[0] == "EXIT"
    assert changes.classify(100, 95)[0] == "HOLD" and changes.classify(100, 80)[0] == "TRIM"


def test_share_classes_merge_but_etfs_from_one_trust_do_not():
    cache = {"02079K305": {"ticker": "GOOGL", "type": "Common Stock"},
             "02079K107": {"ticker": "GOOG", "type": "Common Stock"},
             "78462F103": {"ticker": "SPY", "type": "ETP"},
             "78462F201": {"ticker": "XYZ", "type": "ETP"}}
    k = securities.security_keys(list(cache), cache)
    assert k["02079K305"] == k["02079K107"] == "02079K"
    assert k["78462F103"] != k["78462F201"]


def _bulk_zip():
    def tsv(df):
        return df.to_csv(sep="\t", index=False)
    sub = pd.DataFrame({"ACCESSION_NUMBER": ["x1", "x2"], "FILING_DATE": ["14-NOV-2022", "14-FEB-2023"],
                        "SUBMISSIONTYPE": ["13F-HR", "13F-HR"], "CIK": ["1067983", "1067983"],
                        "PERIODOFREPORT": ["30-SEP-2022", "31-DEC-2022"]})
    cov = pd.DataFrame({"ACCESSION_NUMBER": ["x1", "x2"], "ISAMENDMENT": ["N", "N"], "AMENDMENTTYPE": ["", ""],
                        "FILINGMANAGER_NAME": ["Berkshire Hathaway Inc", "Berkshire Hathaway Inc"]})
    summ = pd.DataFrame({"ACCESSION_NUMBER": ["x1", "x2"], "TABLEENTRYTOTAL": ["1", "1"],
                         "TABLEVALUETOTAL": ["100", "120000"]})
    info = pd.DataFrame({"ACCESSION_NUMBER": ["x1", "x2"], "NAMEOFISSUER": ["APPLE INC", "APPLE INC"],
                         "TITLEOFCLASS": ["COM", "COM"], "CUSIP": ["037833100", "037833100"],
                         "VALUE": ["100", "120000"], "SSHPRNAMT": ["10", "10"], "SSHPRNAMTTYPE": ["SH", "SH"],
                         "PUTCALL": ["", ""]})
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for n, d in [("SUBMISSION.tsv", sub), ("COVERPAGE.tsv", cov), ("SUMMARYPAGE.tsv", summ), ("INFOTABLE.tsv", info)]:
            z.writestr(n, tsv(d))
    return buf.getvalue()


def test_bulk_set_units_and_resolution(tmp_path):
    zp = tmp_path / "set.zip"
    zp.write_bytes(_bulk_zip())
    filings = parse.read_bulk_filings(zp)
    rows = parse.read_bulk_rows(zp)
    assert filings.set_index("accession")["value_total_usd"].to_dict() == {"x1": 100_000, "x2": 120_000}
    assert rows.set_index("accession")["value_usd"].to_dict() == {"x1": 100_000, "x2": 120_000}
    cfg = {"funds": [{"id": "brk", "name": "Berkshire", "group": "value", "match": ["BERKSHIRE", "HATHAWAY"]},
                     {"id": "ghost", "name": "Ghost", "group": "mm", "match": ["NOBODY"]}]}
    tracked, report = resolve.resolve(cfg, filings)
    assert tracked[0]["cik"] == 1067983
    assert {r["id"]: r["status"] for r in report} == {"brk": "resolved", "ghost": "no-13f-filer"}


def test_config_ids_unique_and_groups_known():
    cfg = resolve.load_config()
    ids = [f["id"] for f in cfg["funds"]]
    assert len(ids) == len(set(ids)) and len(ids) >= 100
    assert {f["group"] for f in cfg["funds"]} <= set(cfg["groups"])
    assert all(f.get("cik") or f["match"] for f in cfg["funds"])


def test_backfill_end_to_end_offline(tmp_path, monkeypatch):
    from thirteenf import backfill
    zp = tmp_path / "2023q1_form13f.zip"
    zp.write_bytes(_bulk_zip())
    monkeypatch.setattr(backfill, "OUT", tmp_path / "out")
    monkeypatch.setattr(backfill, "list_sets", lambda: [("https://x/2023q1_form13f.zip", "2023-03-31")])
    monkeypatch.setattr(backfill.edgar, "download", lambda url, dest: zp)
    monkeypatch.setattr(backfill, "load_config", lambda: {
        "groups": {"value": {"consensus": True}},
        "funds": [{"id": "brk", "name": "Berkshire", "group": "value", "match": ["BERKSHIRE"], "status": "active"}]})
    meta = backfill.run("2018-01-01", tmp_path / "cache", keep_zips=True)
    assert meta["tracked"] == 1 and meta["positions"] == 2
    pos = pd.read_parquet(tmp_path / "out" / "positions.parquet")
    assert sorted(pos["period"]) == ["2022-09-30", "2022-12-31"]
    assert (tmp_path / "out" / "books.parquet").exists() and (tmp_path / "out" / "breadth.parquet").exists()


def test_trim_systematic_keeps_book_totals():
    from thirteenf.backfill import trim_systematic
    import thirteenf.backfill as bf
    rows = [{"cik": 9, "period": "2026-09-30", "filed": "2026-11-14", "cusip": f"C{i:08d}", "issuer": "x", "title": "",
             "long_value": float(i), "long_shares": 1.0, "call_value": 0.0, "call_shares": 0.0, "put_value": 0.0,
             "put_shares": 0.0, "prn_value": 0.0} for i in range(1, bf.SYSTEMATIC_TOP + 101)]
    pos = pd.DataFrame(rows)
    t = trim_systematic(pos, {9})
    assert len(t) == bf.SYSTEMATIC_TOP + 1 and t["long_value"].sum() == pos["long_value"].sum()
    assert (t["cusip"] == "OTHER").sum() == 1


def test_name_fallback_exact_only():
    sec = [[320193, "Apple Inc.", "AAPL", "Nasdaq"], [1652044, "Alphabet Inc.", "GOOGL", "Nasdaq"],
           [1, "Acme Corp", "ACM", "NYSE"], [2, "ACME CORP /DE/", "ACX", "NYSE"]]
    cache = {"02079K305": {"ticker": "GOOGL"}}
    n = securities.name_fallback(cache, {"037833100": "APPLE INC", "02079K305": "ALPHABET INC", "00000A100": "ACME CORP",
                                         "99999Z999": "UNKNOWN THING LTD"}, sec)
    assert n == 1 and cache["037833100"]["ticker"] == "AAPL"
    assert "00000A100" not in cache          # two companies share the cleaned name: skipped, not guessed


def test_ftd_fill_exact_symbols():
    cache = {"037833100": {"ticker": "AAPL", "type": "Common Stock"}, "30231G102": {"ticker": "EXMOC", "type": "Common Stock"}}
    ftd = {"67066G104": ("NVDA", "NVIDIA CORP"), "78462F103": ("SPY", "SPDR S&P 500 ETF TRUST"), "037833100": ("AAPL", "APPLE INC"),
           "30231G102": ("XOM", "EXXON MOBIL CORP")}
    n = securities.ftd_fill(cache, ["67066G104", "78462F103", "037833100", "30231G102", "000000000"], ftd)
    assert n == 3 and cache["67066G104"]["ticker"] == "NVDA" and cache["037833100"]["ticker"] == "AAPL"
    assert cache["30231G102"] == {"ticker": "XOM", "type": "Common Stock"}       # the official SEC symbol wins, type kept
    assert securities.is_fund(cache["78462F103"]) and not securities.is_fund(cache["67066G104"])


def test_fix_units_scales_books_reported_in_thousands():
    pos = pd.DataFrame([
        {"cik": 1, "period": "2026-06-30", "long_value": 3_900.0, "long_shares": 50_000.0, "call_value": 10.0, "put_value": 0.0, "prn_value": 0.0},
        {"cik": 2, "period": "2026-06-30", "long_value": 5_000_000.0, "long_shares": 50_000.0, "call_value": 0.0, "put_value": 0.0, "prn_value": 0.0}])
    books = pd.DataFrame([{"cik": 1, "period": "2026-06-30", "long_value": 3_900.0, "call_value": 10.0, "put_value": 0.0, "prn_value": 0.0},
                          {"cik": 2, "period": "2026-06-30", "long_value": 5_000_000.0, "call_value": 0.0, "put_value": 0.0, "prn_value": 0.0}])
    p, b, bad = normalize.fix_units(pos, books)
    assert bad == [(1, "2026-06-30")]
    assert p.loc[0, "long_value"] == 3_900_000 and p.loc[0, "call_value"] == 10_000 and p.loc[1, "long_value"] == 5_000_000
    assert b.loc[0, "long_value"] == 3_900_000


def test_map_cusips_keeps_priority_order(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setattr(securities, "_post", lambda jobs, s: seen.extend(j["idValue"] for j in jobs) or [{"data": []} for _ in jobs])
    monkeypatch.setattr(securities, "PAUSE", 0)
    securities.map_cusips(["ZZZ999999", "AAA111111", "MMM555555"], tmp_path / "m.json")
    assert seen[:3] == ["ZZZ999999", "AAA111111", "MMM555555"]


def test_ftd_files_apply_oldest_to_newest():
    """Fails-to-deliver files live under different paths by era; order must follow the date stamp."""
    from thirteenf import securities
    urls = ["/files/data/fails-deliver-data/cnsfails202605a.zip", "/files/node/add/data_distribution/cnsfails202001b.zip",
            "/files/data/fails-deliver-data/cnsfails202604b.zip"]
    assert [securities.ftd_stamp(u) for u in sorted(urls, key=securities.ftd_stamp)] == ["202001b", "202604b", "202605a"]


def test_sync_skips_old_and_unreadable_filings(monkeypatch):
    from thirteenf import sync
    known = {"0001-26-000001"}
    assert not sync.wanted({"accessionNumber": "0001-26-000001", "reportDate": "2026-06-30"}, known)
    assert not sync.wanted({"accessionNumber": "0001-13-000002", "reportDate": "2013-09-30"}, known)
    assert sync.wanted({"accessionNumber": "0001-26-000003", "reportDate": "2026-09-30"}, known)
    assert not sync.wanted({"accessionNumber": "0001-03-000004", "reportDate": "", "filingDate": "2003-11-14"}, known)
