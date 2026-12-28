from datapackage_pipelines_budgetkey.pipelines.people.company_appointments.maya.maya_nomination_form import MayaForm
from datetime import datetime
import os

# The fixtures are real forms, cut down to the fields that MayaForm reads (and the
# 'previous position' fields, which it must not read). The original pages have ID numbers,
# birth dates, addresses and phone numbers, so don't add a complete page here.
# Names that no test checks are replaced with a made up name.
FIXTURES = os.path.join(os.path.dirname(__file__), 'fixtures')


def get_form(name):
    # Pass the text of the page, like scrape-individual-nomination.py does.
    # The byte order mark that most pages start with stays in the text there too.
    with open(os.path.join(FIXTURES, name), encoding='utf-8') as f:
        return MayaForm(f.read())


def test_form_extract_id():
    # Use a Regular example with HeaderProofValue
    assert get_form("2007_01_235402.htm").id == "2007-01-001909"

    # Use a file that does not contain HeaderProofValue
    assert get_form("2006_11_223729.htm").id == "2006-01-135211"

    # Use a file that has the HeaderProofValue in a seperate table cell from HeaderProof
    assert get_form("2017_01_1074729.htm").id == "2017-01-000544"


def test_form_extract_company_name():
    assert get_form("2007_01_235402.htm").company == 'מת"ב - מערכות תקשורת בכבלים בע"מ'


def test_form_extract_fix_for():
    # Use a file that does not contain a Fix For
    assert get_form("2007_01_235402.htm").fix_for is None

    # A file that does contain a fix for field
    assert get_form("2007_01_234967.htm").fix_for == "2007-01-000229"


def test_form_extract_type():
    assert get_form("2007_01_235402.htm").type == 'ת091'


def test_form_extract_position_start_date():
    #Form Uses the alias TaarichTchilatHaCehuna
    assert get_form("2007_01_235392.htm").position_start_date  \
           == datetime.strptime("01/01/2007", "%d/%m/%Y")

    #Form Uses the alias TaarichTchilatHaKehuna
    assert get_form("2007_01_235402.htm").position_start_date \
           == datetime.strptime("01/01/2007", "%d/%m/%Y")

    #Form Uses the alias TaarichTchilatKehuna
    assert get_form("2007_01_235356.htm").position_start_date \
           == datetime.strptime("29/12/2003", "%d/%m/%Y")

    #Form Uses the alias TaarichTehilatCehuna
    assert get_form("2010_05_537834.htm").position_start_date \
           == datetime.strptime("28/03/2005", "%d/%m/%Y")

    #Form Uses the alias TaarichTehilatKehuna
    assert get_form("2006_08_206625.htm").position_start_date \
           == datetime.strptime("01/07/2004", "%d/%m/%Y")


def test_form_extract_position_end_date():
    #Form Uses the alias TaarichBoChadalLeKahen
    assert get_form("2007_01_235356.htm").position_end_date \
           == datetime.strptime("28/12/2006", "%d/%m/%Y")


def test_form_extract_gender():
    #Empty values do not fail
    assert get_form("2007_01_235402.htm").gender == ""

    #Empty values in the form of "______" fo not fail
    assert get_form("2014_05_896658.htm").gender == ""

    #Example of value of male
    assert get_form("2015_01_941675.htm").gender == "man"

    #Example of value for woman
    assert get_form("2015_01_941652.htm").gender == "woman"


def test_form_extract_full_name():

    # Form Users the alias 'Shem'
    assert get_form("2007_01_235402.htm").full_name == "ברגמן דלי"

    # Form Users the alias 'ShemPriatiVeMishpacha'
    assert get_form("2007_01_235392.htm").full_name == "צ'צ'יק ישראל"

    # Form Users the alias 'ShemMishpahaVePrati'
    assert get_form("2010_05_537834.htm").full_name == "צימר יוסף"

    # Extract for resignation form
    assert get_form("2007_01_235356.htm").full_name == "יהושע נאמן"


def test_form_extract_positions():

    # Form contains a single Job
    assert get_form("2007_01_235402.htm").positions == ['חשב']

    # Form contains multiple job listings
    assert get_form("2006_12_233330.htm").positions == ['סגן מנהל כללי', 'חברת הנהלה', 'מנהלת מערך משאבי אנוש ומינהל']

    # Form contains a job listing from two strings"
    assert get_form("2008_12_408859.htm").positions == ['מנהל כללי', 'נושא משרה בכירה בתאגיד נשלט בעל השפעה מהותית על התאגיד: מנכ"ל אסים נדל"ן בע"מ, חברה בת של החברה (להלן: "אסים נדל"ן")']


def test_form_extract_quit_reason():

    assert get_form("2007_01_235356.htm").quit_reason =='סיום כהונה'

    assert get_form("2007_01_235296.htm").quit_reason =='התפטרות'

    assert get_form("2007_01_235236.htm").quit_reason =='פיטורין'

    assert get_form("2007_01_235092.htm").quit_reason =='אחר'

