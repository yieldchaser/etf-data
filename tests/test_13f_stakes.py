"""13D/13G parsing: structured XML schedules and legacy text."""
from thirteenf import stakes

XML = b"""<edgarSubmission xmlns="http://www.sec.gov/edgar/schedule13D"><formData><coverPageHeader>
<securitiesClassTitle>Class A</securitiesClassTitle><dateOfEvent>09/15/2026</dateOfEvent>
<issuerInfo><issuerCIK>0001234567</issuerCIK><issuerCUSIP>778920306</issuerCUSIP><issuerName>SharonAI Holdings Inc.</issuerName></issuerInfo>
</coverPageHeader><reportingPersons><reportingPersonInfo><aggregateAmountOwned>8070950</aggregateAmountOwned><percentOfClass>21.1</percentOfClass></reportingPersonInfo>
<reportingPersonInfo><aggregateAmountOwned>8070950</aggregateAmountOwned><percentOfClass>21.1</percentOfClass></reportingPersonInfo></reportingPersons></formData></edgarSubmission>"""

TEXT = """SCHEDULE 13D  CORE SCIENTIFIC, INC. (Name of Issuer) Common Stock 21874A106 (CUSIP Number)
July 15, 2026 (Date of Event Which Requires Filing of this Statement)
11. AGGREGATE AMOUNT BENEFICIALLY OWNED BY EACH REPORTING PERSON 14,089,395
13. PERCENT OF CLASS REPRESENTED BY AMOUNT IN ROW (11) 4.4%"""


def test_xml_schedule():
    d = stakes.parse_xml_schedule(XML)
    assert d["issuer"] == "SharonAI Holdings Inc." and d["pct"] == 21.1 and d["shares"] == 8070950
    assert d["event"] == "09/15/2026" and d["cusip"] == "778920306"


def test_text_schedule():
    d = stakes.parse_text_schedule(TEXT)
    assert d["pct"] == 4.4 and d["shares"] == 14089395 and d["cusip"] == "21874A106" and d["event"] == "July 15, 2026"


def test_subject_company_header():
    h = "FILER:\n COMPANY DATA:\n COMPANY CONFORMED NAME: SITUATIONAL AWARENESS LP\nSUBJECT COMPANY:\n\tCOMPANY DATA:\n\t\tCOMPANY CONFORMED NAME:\t\t\tCORE SCIENTIFIC, INC./TX\n\t\tCENTRAL INDEX KEY:\t\t\t0001839341\n"
    assert stakes._subject(h) == ("CORE SCIENTIFIC, INC./TX", "0001839341")
