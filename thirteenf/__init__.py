"""13F hedge-fund intelligence: EDGAR ingestion, normalisation and signals.

Data flow
    bulk.py      SEC quarterly Form 13F data sets (every filer) -> history, breadth, Scout
    xmlfiling.py one filing's information table (daily sync of tracked funds)
    normalize.py rows -> one record per (fund, quarter, issuer); options kept apart
    securities.py CUSIP -> ticker / sector (OpenFIGI, cached)
    changes.py   quarter-over-quarter actions, split-adjusted
    stakes.py    13D / 13G stake filings
    signals.py   consensus, fund metrics, heatmaps, steady trends
    build.py     CLI that ties it together and writes docs/data/13f/*.json
"""
