"""Each template that the offices use, with an order or two that look like the ones in the published files"""
import datetime
import io
from decimal import Decimal

import openpyxl
import pytest

from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_workbook as W

URL = 'https://www.gov.il/BlobFolder/dynamiccollectorresultitem/item/he/report.xlsx'

# Merkava, 2015-2024: codes and amounts are numbers, and headers are padded
OLD = {
    'שם חברה      ': 'משרד הפנים', 'תאור של ארגון רכש': 'כללי משרד הפנים', 'שם אתר': 'משרד הפנים',
    'תקנה תקציבית': 6200153, 'תיאור תקנה תקציבית': 'פעולות פס"ח וחירום', 'הזמנת רכש': 4501054924.0,
    'מטרת התקשרות': 'שירותי אחזקה ', 'תאריך יצירת ההזמנה': '11.05.2015', 'סיום תקופת תוקף': '          ',
    'קוד ספק': 40004578, 'שם הספק': 'א. דינמיקה', 'מספר ח"פ': 511526071, 'ערך ההזמנה כולל מע"מ': '1,331,097.30',
    'מטבע': 'ILS', 'ביצוע חשבוניות במטבע מקומי כולל מע"מ והצ': 330494.58, 'מטבע חשבונית': 'ILS',
    'אופן רכישה': 'תקנה 1ב - מכרז פומבי רגיל', 'מס\' פנייה במנו"ף/מנור"': 562567, 'סיבת פטור': None,
    'הזמנה רגישה': 'לא',
}
# Merkava, since Q3 2024
NEW = {
    'שם חברה': 'משרד הכלכלה והתעשייה', 'תיאור': 'משרד הכלכלה והתעשייה', 'שם אתר': 'משרד הכלכלה והתעשייה',
    'פריט התחייבות': '76-10-01-04', 'שם פריט התחייבות': 'הקמת והרחבת אזורי', 'מסמך רכש': '4501525296',
    'מטרת התקשרות': 'פיתוח אזור תעשיה', 'תאריך מסמך': datetime.datetime(2018, 1, 7),
    'סיום תקופת תוקף': datetime.datetime(2025, 12, 31), 'קוד ספק': '20000212', 'שם ספק': 'מ. א. אשכול',
    'מספר ח"פ': '500262381', 'ערך ההזמנה כולל מע"מ': 15515573.16, 'מטבע': 'ILS',
    'ב. חשבוניות מצטבר + מע"מ והצמדות במט"מ': 2192920.0, 'מטבע חשבונית': 'ILS',
    'אופן רכישה מקור': 'התקשרות עם גופים ממשלתיים', 'מספר פניית פרסום': None, 'סיבות פטור': None,
    "ביצוע חשבוניות  לתקופת הדוח' במטבע מקומי": 800454.0, 'סכום אופציה במטבע מקומי': '         0.00',
}
# Government hospitals, since 2025
HOSPITAL = {
    'הזמנה רגישה': 'לא', 'תיאור קוד חברה': 'המרכז הרפואי ע"ש אברבנאל', 'תיאור ארגון רכש': 'בית חולים אברבנאל',
    'תיאור אתר': 'אברבנאל', 'תקנה תקציבית': '93050120', 'תיאור תקנה תקציבית': 'תקציב קניות בית חולים',
    'מספר הזמנה': '4010005469', 'מטרת התקשרות': 'מזון: מוצרי חלב', 'תאריך יצירת הזמנה': datetime.datetime(2025, 7, 1),
    'ספק': '1000747', 'שם ספק': 'שטראוס גרופ בע"מ', 'ח"פ ספק': '520003781', 'ערך הזמנה כולל מע"מ': 962.6, 'מטבע': 'ILS',
    'ביצוע חשבוניות מצטבר כולל מע"מ': 980.58, 'ביצוע חשבוניות לתקופת הדו"ח': 980.58, 'מטבע חשבונית': 'ILS',
    'אופן רכישה תיאור': 'פטור ממכרז', 'מספר מנוף': None, 'סיבת פטור': '88',
    'סיבת פטור ממכרז תיאור': 'תקנה 3(4)(ב)(1) - התקשרות המשך', 'סיבת הרגישות': None,
}
# The Water Authority
WATER = {
    'מס"ד': 1, 'מסמך רכישה': 4502316943, 'שם חברה': 'הרשות למים ולביוב', 'מספר תקנה': '41-30-01-10',
    'שם תקנה': 'משאבי אנוש והדרכה', 'ספק': 10000035, 'שם הספק': 'משרד החוץ', 'טקסט כותרת': 'כנס',
    'התחלת תקופת תוקף': datetime.datetime(2023, 5, 3), 'סיום תקופת תוקף': datetime.datetime(2023, 5, 5),
    'מספר רישום מע"מ': 500101076, 'מטבע': 'ILS', 'ערך הזמנה כולל מע"מ': 1961.32,
    'ביצוע חשבוניות כולל מע"מ והצמדות במט"מ': 2030.82, 'ביצוע ערך קבלות הטובין במט"מ': 1961.32,
    'הזמנות רגישות ': 'N',
}


def workbook(*sheets):
    """Each sheet is a list of rows"""
    book = openpyxl.Workbook()
    book.remove(book.active)
    for i, rows in enumerate(sheets):
        sheet = book.create_sheet('sheet%d' % i)
        for row in rows:
            sheet.append(row)
    out = io.BytesIO()
    book.save(out)
    return out.getvalue()


def sheet(*orders, before=()):
    return [*before, list(orders[0]), *(list(order.values()) for order in orders)]


def read(*sheets):
    return W.read_report(workbook(*sheets), URL)


@pytest.mark.parametrize('order,expected', [
    (OLD, dict(order_id='4501054924', budget_code='0006200153', volume=Decimal('1331097.30'),
               executed=Decimal('330494.58'), order_date=datetime.date(2015, 5, 11), end_date=None,
               company_id='511526071', supplier_code='40004578', supplier_name='א. דינמיקה', purpose='שירותי אחזקה',
               manof_ref='562567', purchase_method='תקנה 1ב - מכרז פומבי רגיל', sensitive_order=False,
               publisher='משרד הפנים', purchasing_unit='משרד הפנים', currency='ILS')),
    (NEW, dict(order_id='4501525296', budget_code='0076100104', volume=Decimal('15515573.16'),
               executed=Decimal('2192920'), order_date=datetime.date(2018, 1, 7), end_date=datetime.date(2025, 12, 31),
               company_id='500262381', supplier_name='מ. א. אשכול', budget_title='הקמת והרחבת אזורי')),
    (HOSPITAL, dict(order_id='4010005469', budget_code='0093050120', volume=Decimal('962.6'),
                    executed=Decimal('980.58'), company_id='520003781', supplier_code='1000747',
                    publisher='המרכז הרפואי ע"ש אברבנאל', purchasing_unit='אברבנאל',
                    exemption_reason='תקנה 3(4)(ב)(1) - התקשרות המשך', purchase_method='פטור ממכרז')),
    (WATER, dict(order_id='4502316943', budget_code='0041300110', volume=Decimal('1961.32'),
                 executed=Decimal('2030.82'), company_id='500101076', purpose='כנס',
                 budget_title='משאבי אנוש והדרכה', start_date=datetime.date(2023, 5, 3))),
])
def test_templates(order, expected):
    report = read(sheet(order))
    assert report.error is None
    assert report.unknown == []
    assert report.dropped == {}
    row, = report.rows
    assert {k: row[k] for k in expected} == expected


def test_titles_before_the_headers_totals_and_repeated_headers():
    rows = sheet(OLD, before=[['דו"ח התקשרויות רבעון 2'], []])
    rows += [list(OLD), [], ['הערה'], dict(OLD, **{'הזמנת רכש': 'סה"כ', 'תקנה תקציבית': None}).values()]
    report = read([list(row) for row in rows])
    assert len(report.rows) == 1
    assert report.dropped == {}


def test_missing_amounts_are_not_zeros():
    order = {k: v for k, v in OLD.items() if not k.startswith('ביצוע')}
    report = read(sheet(order))
    assert report.rows[0]['executed'] is None
    assert report.missing == ['executed']
    assert read(sheet(dict(OLD, **{'ביצוע חשבוניות במטבע מקומי כולל מע"מ והצ': 0}))).rows[0]['executed'] == 0


def test_unusable_rows_are_counted():
    report = read(sheet(
        OLD,
        dict(OLD, **{'הזמנת רכש': 1, 'תקנה תקציבית': None}),
        dict(OLD, **{'הזמנת רכש': 2, 'תקנה תקציבית': 123}),
        dict(OLD, **{'הזמנת רכש': 3, 'ערך ההזמנה כולל מע"מ': 'ILS'}),
        dict(OLD, **{'הזמנת רכש': 'הזמנת רכש רגישה'}),
        dict(OLD, **{'הזמנת רכש': 4, 'תקנה תקציבית': None, 'הזמנה רגישה': 'כן'}),
        dict(OLD, **{'הזמנת רכש': None, 'הזמנה רגישה': 'כן'}),
    ))
    assert len(report.rows) == 1
    assert report.dropped == {'no budget code': 1, 'budget code': 1, 'amount': 1, 'sensitive order': 3}


def test_all_rows_unusable():
    report = read(sheet(dict(OLD, **{'תקנה תקציבית': None})))
    assert report.error == 'No usable rows: no budget code (1)'


def test_no_headers():
    assert read([list(OLD.values())]).error == 'sheet0: No header row'
    assert 'budget_code' in read(sheet({k: v for k, v in OLD.items() if k != 'תקנה תקציבית'})).error


def test_parts_of_an_order_add_up():
    paid = 'ביצוע חשבוניות במטבע מקומי כולל מע"מ והצ'
    invoiced = dict(OLD, **{'ערך ההזמנה כולל מע"מ': 100, paid: 90})
    rest = dict(OLD, **{'ערך ההזמנה כולל מע"מ': 50, paid: 0, 'מטבע חשבונית': None})
    other_item = dict(rest, **{'תקנה תקציבית': 6200154})
    report = read(sheet(invoiced, rest, other_item, invoiced))      # The last one is a copy, not a part
    assert [(row['budget_code'], row['volume'], row['executed']) for row in report.rows] == [
        ('0006200153', 150, 90), ('0006200154', 50, 0)]


def test_sheets_of_several_quarters_do_not_add_up():
    paid = 'ביצוע חשבוניות במטבע מקומי כולל מע"מ והצ'
    quarters = [dict(OLD, **{paid: amount}) for amount in (30, 20, 10)]
    for order in (quarters, quarters[::-1]):
        row, = read(*(sheet(quarter) for quarter in order)).rows
        assert row['executed'] == 30


def test_company_id_from_columns_that_hold_personal_ids():
    for value, expected in (('520003781', '520003781'), ('032075616', None), ('0', None), (None, None)):
        assert read(sheet(dict(HOSPITAL, **{'ח"פ ספק': value}))).rows[0]['company_id'] == expected


def test_redacted_order_ids_stay_apart():
    orders = [dict(OLD, **{'הזמנת רכש': 'חסוי', 'שם הספק': name}) for name in 'אב']
    ids = [row['order_id'] for row in read(sheet(*orders)).rows]
    assert len(set(ids)) == 2
    assert ids == [row['order_id'] for row in read(sheet(*orders)).rows]


@pytest.mark.parametrize('value,expected', [
    ('         0.00', 0), ('1,234.5', Decimal('1234.5')), (12, 12), ('', None), (None, None), ('-', None),
    (datetime.datetime(1934, 12, 31, 14, 9, 36), Decimal('12784.59')), (datetime.time(0, 0), 0),
])
def test_amount(value, expected):
    assert W.amount(value) == expected


@pytest.mark.parametrize('value,expected', [
    (42136, datetime.date(2015, 5, 12)), ('42136', datetime.date(2015, 5, 12)), ('11.05.15', datetime.date(2015, 5, 11)),
    ('2015-05-11 00:00:00', datetime.date(2015, 5, 11)), ('  ', None), ('31.02.2015', None), ('אין', None),
])
def test_date(value, expected):
    assert W.date(value) == expected
