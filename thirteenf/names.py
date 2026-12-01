"""Display names: SEC / OpenFIGI names are upper-case with share-class and ADR suffixes."""
from __future__ import annotations

import re

KEEP_UPPER = {"AMD", "IBM", "CRH", "GDS", "ASML", "TSMC", "ETF", "LLC", "LP", "LLP", "NV", "SA", "AG", "SE", "PLC", "REIT",
              "US", "USA", "AI", "II", "III", "IV", "HP", "UBS", "SPDR", "MSCI", "S&P", "NYSE", "BHP", "RTX", "GE", "AT&T",
              "CVS", "HCA", "KLA", "ON", "ARM", "AES", "DR", "ADR", "UK", "HK", "SPX", "QQQ", "TCI", "GQG", "RA", "DME",
              "PDT", "AQR", "ARK", "IMC", "SIG", "D1", "NXP", "ASM", "SAP", "BYD", "JD", "LPL", "MSC", "EQT", "CF", "NRG"}
SMALL = {"OF", "AND", "THE", "FOR", "IN", "ON", "AT", "DE"}
TITLE = {"LTD": "Ltd", "INC": "Inc", "CORP": "Corp", "CO": "Co", "PLC": "plc", "HLDGS": "Holdings", "TECHN": "Technologies"}
DROP = [r"/CAYMAN.*$", r"[-\s]+NY\s+SHS$", r"-US$", r"\s*[-/]?\s*\bCL(ASS)?\s*[A-Z]\b.*$",
        r"\s*[-/]?\s*\b(SP(ONSORED)?\s*)?ADR\b.*$", r"\s*-\s*[A-Z]$", r"/THE$", r"\s*/[A-Z]{2,3}/?$", r"\s+COM(MON)?(\s+STOCK)?$", r"\s+ORD(INARY)?(\s+SHS)?$", r"\*+$"]


def clean(name: str) -> str:
    s = re.sub(r"\s+", " ", str(name or "").upper()).strip()
    for pat in DROP:
        s = re.sub(pat, "", s).strip(" -/,")
    words = []
    for i, w in enumerate(s.split(" ")):
        core = re.sub(r"[^A-Z0-9&]", "", w)
        if core in TITLE:
            words.append(w.replace(core, TITLE[core]))
        elif core in KEEP_UPPER or (len(core) <= 3 and core and not re.search(r"[AEIOUY]", core)):
            words.append(w)
        elif core in SMALL and i:
            words.append(w.lower())
        else:
            cap = "-".join(part.capitalize() for part in w.split("-"))
            words.append(re.sub(r"(?<=[A-Za-z])\.([A-Za-z]+)", lambda m: "." + m.group(1).lower(), cap))
    return " ".join(words)


NON_MANAGER = re.compile(r"\bTRUST CO(MPANY)?\b|\bNATIONAL ASSOCIATION\b|\bBANK\b|\bN\.?A\.?$|PENSION|RETIREMENT|"
                         r"EMPLOYEES|SAVINGS PLAN|\bESOP\b|TEACHERS|INSURANCE CO|ASSURANCE", re.I)


def is_manager(name: str) -> bool:
    """False for trust companies, banks and pension plans (not investment managers)."""
    return not NON_MANAGER.search(str(name or ""))
