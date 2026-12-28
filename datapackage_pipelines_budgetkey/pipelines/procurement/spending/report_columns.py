"""The columns of the quarterly contract reports: the one place that says which header means what.

Offices publish the same Merkava report on several templates, and the templates change without notice (Q3 2024, then
again during 2025). `map_headers` reads a header row against the definitions below and says what it recognised, what
is missing and what it has never seen, so a new template shows up as a rejected or flagged report and not as zeros.

To support a new header, add it to FIELDS, or to IGNORED if we don't load it, and bump the revision of
quarterly-contract-spending-reports in pipeline-spec.yaml. Every run reads all the reports again, so nothing else has
to be reloaded by hand.
"""
import collections
import re

# field -> its headers, by priority: when a report has several of them, each row takes the first non-empty one.
FIELDS = {
    # The cumulative amount paid. Never map the per-period amount here ("ביצוע חשבוניות לתקופת הדוח"): see IGNORED.
    'executed': [
        'ביצוע חשבוניות במטבע מקומי כולל מע"מ והצמדות',
        'ביצוע חשבוניות מצטבר כולל מע"מ והצמדות',
        'ביצוע חשבוניות במטבע מקומי כולל מע"מ והצ',
        'ביצוע חשבוניות במטבע מקומי כולל מע"מ והצ בש"ח',
        'ביצוע חשבוניות כולל מע"מ',
        'ביצוע חשבוניות במטבע מקומי כולל מע"מ',
        'ביצוע חשבוניות מצטבר כולל מע"מ',
        'ב. חשבוניות מצטבר + מע"מ והצמדות במט"מ',
        'ביצוע חשבוניות כולל מע"מ והצמדות במט"מ',
        'ביצוע חשבונית כולל מע"מ',
        'ביצוע חשבו',
        'ביצוע ערך קבלות הטובין במט"מ',
    ],
    'manof_ref': [
        'מס\' פנייה במנו"ף/מנור"',
        'מס\' פנייה במנו"ף/מנור',
        'מס\' פנייה במנו"ף/ מנור"',
        'מספר פנייה במנו"ף',
        "מס' פנייה",
        'מספר פניית פרסום',
        'מספר מנוף',
        "מס' פניה במנוף/מנור",
    ],
    'volume': [
        'ערך ההזמנה כולל מע"מ',
        'ערך ההזמנה כולל מע"מ בש"ח',
        'ערך הזמנה כולל מע"מ',
        'ערך הזמנה + מע"מ',
        'ערך הזמנה במ.ט.מ',
        'ערך ההזמנה',
    ],
    'purchase_method': [
        'אופן רכישה',
        'אופן רכישה מעודכן',
        'אופן רכישה מקור',
        'אופן רכישה תיאור',
    ],
    'sensitive_order': [
        'הזמנה רגישה',
        'הזמנה רגיש',
        'הזמנות רגישות',
        'הזמנמה רגישה',
        'רגיש',
    ],
    'order_id': [
        'הזמנת רכש',
        'מספר הזמנה',
        'מסמך רכש',
        'מסמך רכישה',
    ],
    'currency': [
        'מטבע חשבונית',
        'מטבע',
        'מטבע הזמנה',
    ],
    'purpose': [
        'מטרת התקשרות-הטור לדיווח',
        'מטרת התקשרות (חדש)',
        'מטרת ההתקשרות - נוסח לפרסום',
        'מטרת ההתקשרות מטוייב',
        'מטרת התקשרות',
        'מטרת ההתקשרות',
        'מטרת התקשרות + תאור התחייבות',
        'תאור התחייבות (מרכבה)',
        'תאור ההזמנה',
        'תיאור ההתקשרות',
        'טקסט כותרת',
    ],
    'exemption_reason': [
        'סיבת פטור ממכרז תיאור / אופן רכישה',
        'סיבת פטור ממכרז תיאור',
        'סיבת פטור',
        'סיבות פטור',
        'סיבת הפטור',
    ],
    'end_date': [
        'סיום תקופת תוקף',
        'תאריך סיום תוקף',
        'סיום תקופת',
    ],
    'purchasing_unit_code': [
        'קבוצה רוכשת',
        'קבוצת רכש',
    ],
    'supplier_code': [
        'קוד ספק',
        'ספק',
        'קוד חברה',
    ],
    'purchasing_unit': [
        'שם אתר',
        'שם האתר',
        'תיאור אתר',
    ],
    'supplier_name': [
        'שם הספק',
        'שם ספק',
    ],
    'publisher': [
        'שם חברה',
        'שם החברה',
        'שם חברה/אתר',
        'תיאור קוד חברה',
    ],
    'buyer_description': [
        'תאור של ארגון רכש',
        'תאור של ארגון הרכש',
        'תיאור ארגון רכש',
        'תיאור',
    ],
    'order_date': [
        'תאריך יצירת ההזמנה',
        'תאריך יצירת הזמנה',
        'תאריך מסמך',
        'תאריך יציר',
    ],
    'start_date': [
        'התחלת תקופת תוקף',
    ],
    'budget_title': [
        'תיאור תקנה תקציבית',
        'תאור תקנה תקציבית',
        'תיאור פריט התחייבות',
        'שם תקנה',
        'שם פריט התחייבות',
    ],
    'budget_code': [
        'תקנה תקציבית',
        'תקנה',
        'פריט התחייבות',
        'מספר תקנה',
    ],
    'explanation': [
        'הבהרות',
        'תיאור חומר',
    ],
    'company_id': [
        'מספר ח"פ',
        'מספר ח.פ',
    ],
    # These also hold ID numbers of private people, so only company numbers are taken from them, as the company_id.
    'supplier_id': [
        'ח"פ ספק',
        'מספר מזהה',
        'מספר רישום מע"מ',
    ],
}

# Known headers that we don't load, on purpose.
IGNORED = [
    # The amount paid during the period of the report: a flow, while `executed` is the cumulative amount
    "ביצוע חשבוניות לתקופת הדוח' במטבע מקומי",
    'ביצוע חשבוניות לתקופת הדו"ח',
    'ערך הזמנה ללא מע"מ',
    # Options and continued contracts
    'תאריך מימוש אופציה', 'מספר פניית מימוש אופציה', 'סכום אופציה במטבע מקומי', 'סכום אופציה מצטבר במטבע מקומי',
    'תאריך התקשרות המשך', 'סיבת התקשרות המשך', 'מספר פניית התקשרות המשך', 'סכום התקשרות המשך במטבע מקומי',
    'סכום התקשרות מצטבר במטבע מקומי',
    'תאריך מימו', 'מספר פניית', 'סכום אופצי', 'תאריך התקש', 'סיבת התקשר', 'סכום התקשר',
    # Why an order is sensitive, or its details were removed
    'תאור סיבת רגישות', 'סיבת הרגישות', 'סיבת רגישות', 'סיבת רגישו', 'סיבת השחרה/מחיקה', 'סיבת השחרה',
    'טעמי השחרת/מחיקת המידע', 'עילת השחרה', '9(א)(1)-ביטחון המדינה',
    # Internal codes and descriptions
    'חברה / קופה', 'ארגון רכש', 'אתר', 'אתר אחסון', 'תיאור אתר אחסון', 'תיאור קבוצת רכש', 'קוד אופן רכישה', 'חומר',
    'שורת הזמנת רכש', 'פריט', 'טקסט ארוך שורת הזמנה', 'טיוטה', 'אושר לפרסום', 'הערות', 'מטבע מקומי', 'מס"ד',
    'יתרת הזמנות נומינלית + מעמ', 'יתרת הזמנות משוערכת בניכוי חשבוניות במטמ', 'יתרת הזמנות משוערכת בניכוי תשלומים',
    'יתרת הזמנות נומינלית כולל מע"מ', 'ערך הזמנה במט"מ', 'יתרה', 'אחוז ביצוע', 'אחוז ביצוע נומינלי', 'כמות',
    'סימוכין שלך', 'סימוכין שלנו', 'הזמנה+תקנה', 'מרכז קרנות', 'תיאור מרכז קרנות', 'סיווג', 'סוג מסמך רכישה', 'הסכם',
    'יוצר הזמנה', 'יוצר ההזמנה', 'שם יוצר ההזמנה', 'לא שלם', 'סמן הצמדה', 'סמן אירכוב', 'סמן גירסה', 'אחריות', 'יחידה',
    'ארגון רוכש', 'שם קבוצת רכש', 'שם קבוצה רוכשת', 'דורש', 'שם דורש', 'תנאי תשלום', 'תאריך שחרור הזמנה',
    'הזמנה תשלח לפורטל', 'ספק פורטל', 'מחוזות', 'שייכות למשרד', 'הערות כספים', 'טווח תאריכים תחתון',
    'טווח תאריכים עליון',
    # Marks that the offices make while they check the report
    'קיום מטרת התקשרות בבנק', 'קיום הזמנה בחופש המידע רבעון 1+2', 'קיום הזמנה בחופש המידע רבעון 1-2',
    'קיום הזמנה בחופש המידע רבעון 1-3', 'קיום הזמנה בחופש המידע רבעון 1-4', 'חופש מידע',
]

# A sheet without these isn't a contracts report.
REQUIRED = ['order_id', 'budget_code', 'volume']

# Fields every template has had: a report without one is loaded, and flagged.
EXPECTED = ['executed', 'supplier_name', 'purpose', 'purchase_method', 'budget_title', 'order_date']

# What a header of a paid amount looks like. If `executed` is missing and there's an unknown header like this, the
# report is rejected: it does say how much was paid, and we'd be publishing that we don't know.
AMOUNT_HINT = re.compile('ביצוע|חשבוניות|תשלום|תשלומים|שולם|מצטבר')

Mapping = collections.namedtuple('Mapping', ['columns', 'missing', 'unknown', 'problem'])

QUOTES = str.maketrans({'״': '"', '“': '"', '”': '"', '׳': "'", '’': "'", '`': "'"})
# The names that Excel gives to the empty columns of a table
DEFAULT_HEADER = re.compile('(עמודה|Column)[0-9]+')

INVISIBLE = re.compile('[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]')


def normalize(header):
    """Headers differ between files in whitespace, quote characters and invisible direction marks."""
    if header is None:
        return ''
    header = INVISIBLE.sub('', str(header)).translate(QUOTES).replace("''", '"')
    return ' '.join(header.split())


def _index():
    index = {}
    for field, headers in FIELDS.items():
        for priority, header in enumerate(headers):
            header = normalize(header)
            assert header not in index, '%s is listed twice' % header
            index[header] = (field, priority)
    for header in IGNORED:
        assert normalize(header) not in index, '%s is both loaded and ignored' % header
    return index


INDEX = _index()
IGNORED_HEADERS = set(map(normalize, IGNORED))


def map_headers(headers):
    """Maps a header row. `columns` is {field: [column numbers, by priority]}; `problem` is why the sheet can't be
    loaded, or None."""
    found = collections.defaultdict(list)
    unknown = []
    for column, header in enumerate(map(normalize, headers)):
        if not header:
            continue
        if header in INDEX:
            field, priority = INDEX[header]
            found[field].append((priority, column))
        elif not (header in IGNORED_HEADERS or header in unknown or DEFAULT_HEADER.fullmatch(header)):
            unknown.append(header)
    columns = {field: [column for _, column in sorted(found[field])] for field in FIELDS if field in found}
    missing = [field for field in REQUIRED + EXPECTED if field not in columns]

    problem = None
    missing_required = [field for field in REQUIRED if field in missing]
    amounts = [header for header in unknown if AMOUNT_HINT.search(header)]
    if missing_required:
        problem = 'No column for %s' % ', '.join(missing_required)
    elif 'executed' in missing and amounts:
        problem = 'No column for executed, but there are unknown amounts: %s' % ', '.join(amounts)
    return Mapping(columns, missing, unknown, problem)
