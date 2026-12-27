from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_columns import FIELDS, map_headers, normalize

REQUIRED = ['הזמנת רכש', 'תקנה תקציבית', 'ערך ההזמנה כולל מע"מ']


def test_headers_differ_in_spaces_quotes_and_marks():
    assert normalize('ביצוע חשבוניות  מצטבר\n כולל מע״מ והצמדות ') == 'ביצוע חשבוניות מצטבר כולל מע"מ והצמדות'
    assert normalize("\u200fמס’ פנייה\xa0במנו''ף/מנור\"") == 'מס\' פנייה במנו"ף/מנור"'
    assert normalize(None) == ''


def test_columns_are_ordered_by_priority():
    # The currency of the order comes first in the report, and the currency of the invoice is the one we want
    mapping = map_headers(REQUIRED + ['מטבע', 'מטבע חשבונית'])
    assert mapping.columns['currency'] == [4, 3]
    assert mapping.problem is None


def test_missing_required_column():
    assert map_headers(['הזמנת רכש', 'ערך ההזמנה כולל מע"מ']).problem == 'No column for budget_code'


def test_missing_amounts_are_reported():
    mapping = map_headers(REQUIRED)
    assert mapping.problem is None
    assert 'executed' in mapping.missing


def test_unknown_amount_header_is_a_problem_only_without_a_known_one():
    unknown = 'סך חשבוניות ששולם'
    mapping = map_headers(REQUIRED + [unknown])
    assert unknown in mapping.problem
    mapping = map_headers(REQUIRED + [unknown, 'ביצוע חשבוניות כולל מע"מ'])
    assert mapping.problem is None
    assert mapping.unknown == [unknown]


def test_amount_of_the_period_is_not_the_cumulative_amount():
    for header in ("ביצוע חשבוניות  לתקופת הדוח' במטבע מקומי", 'ביצוע חשבוניות לתקופת הדו"ח'):
        mapping = map_headers(REQUIRED + [header])
        assert 'executed' not in mapping.columns
        assert mapping.unknown == []


def test_default_column_names_are_not_unknown_headers():
    assert map_headers(REQUIRED + ['עמודה1', 'עמודה16384', 'עמודה חדשה']).unknown == ['עמודה חדשה']


def test_all_headers_are_mapped_to_their_field():
    for field, headers in FIELDS.items():
        for header in headers:
            assert map_headers([header]).columns == {field: [0]}
