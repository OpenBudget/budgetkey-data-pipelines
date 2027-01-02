import datetime
import io
from decimal import Decimal

import openpyxl
import pytest

from datapackage_pipelines_budgetkey.pipelines.budget.national.changes import past_years
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.original import (
    current_year_fixes, national_budget_changes)
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.original.national_budget_changes import (
    FIRST_YEARS, HEADER_ROWS, fix_values, in_shekels, parse_date)
from tests.budget.budget_changes_helpers import (
    AMOUNTS, CHANGE_FIELDS, read_package, read_table, run_flow, tables, write_package)
from tests.budget.test_budget_changes_past_years import Storage

PREFIX = 'yearly-budgets/BudgetChanges_past_approv_data_'


# national-budget-changes

def test_there_is_a_file_for_each_year():
    years = [int(file[:4]) for file in FIRST_YEARS] + list(HEADER_ROWS)
    assert years == list(range(2005, past_years.FIRST_YEAR))


@pytest.mark.parametrize('text,expected', [
    ('08/07/2026', datetime.date(2026, 7, 8)),
    ('2012-12-25T00:00:00', datetime.date(2012, 12, 25)),
    ('12/25/14', datetime.date(2014, 12, 25)),
    ('', None), ('  ', None), (None, None),
    ('soon', 'soon'),
])
def test_dates(text, expected):
    assert parse_date(text) == expected


@pytest.mark.parametrize('amount,expected', [
    ('1,234', '1234000'), ('-56', '-56000'), ('', '000'),
    (1.5, 1500.0), (Decimal('2'), Decimal('2000')),
    (None, 0),
])
def test_amounts_are_in_thousands(amount, expected):
    assert in_shekels(amount) == expected


def test_rows_without_a_budget_code_are_left_out():
    def row(code):
        return dict(budget_code=code, date='', personnel_max_diff='2.5', **dict.fromkeys(AMOUNTS[:4], '1'))
    rows = list(fix_values([row(code) for code in (' 201020 ', None, '', '  ', '00201021')]))
    assert [r['budget_code'] for r in rows] == ['00201020', '00201021']
    assert rows[0] == dict(budget_code='00201020', date=None, personnel_max_diff='2.5',
                           **dict.fromkeys(AMOUNTS[:4], '1000'))


HEADERS = ['שנה', 'סעיף', 'מספר בקשה', 'שם שינוי', 'שם סוג בקשה', 'מספר תוכנית', 'שם תוכנית', 'תיאור בקשה',
           'מספר וועדה', 'תאריך אישור', 'סכום השינוי: הוצאות נטו', 'סכום השינוי: הוצאה מותנית',
           'סכום השינוי: הכנסה מיועדת', 'סכום השינוי: הרשאה להתחייב', 'סכום השינוי: שיא כח אדם', 'עמודה אחרת']


def gov_file(year, *rows, rows_before=3):
    """As in gov.il: a few rows before the headers, and Excel formulas around the texts"""
    lines = ['דו"ח'] * rows_before + [','.join(HEADERS)]
    for code, title, net, date in rows:
        lines.append('="%s",="20","0007",="שינוי",="סוג",="%s","%s",="בקשה","12",%s,"%s","0","-1,000","","0.5","x"' % (
            year, code, title, date, net))
    return '\r\n'.join(lines).encode('windows-1255')


@pytest.fixture
def sources(tmp_path, monkeypatch):
    """A January: gov.il has the first file of 2027, and 2026 is in our bucket"""
    workbook = openpyxl.Workbook()
    workbook.active.append(['שנה', 'סעיף מוביל', 'מספר בקשה', 'קוד שינוי', 'קוד תוכנית', 'שם תוכנית', 'הוצאות נטו',
                            'הוצאה מותנית בהכנסה', 'הכנסה מיועדת', 'הרשאה להתחייב', 'שיא כא', 'תאריך אישור'])
    workbook.active.append([2005, 20, 1, 3, 201020, 'ישן', -1234, 0, 0, 5, 1.5, datetime.datetime(2005, 3, 4)])
    content = io.BytesIO()
    workbook.save(content)
    (tmp_path / '2005.xlsx').write_bytes(content.getvalue())
    (tmp_path / '2014.csv').write_bytes(gov_file(2014, ('201021', 'תכנית', '1,500', '08/07/2014'), ('', 'סך הכל', '9', ''),
                                                 rows_before=1))
    storage = Storage({PREFIX + '2026.csv': gov_file(2026, ('201022', '', '26', '09/07/2026'))})
    current = {
        'approved-url': gov_file(2027, ('201023', 'תכנית', '27', '10/01/2027')),
        'pending-url': gov_file(2027, ('201024', 'תכנית', '28', '')),
    }

    def download(url):
        return current[url] if url in current else open(url, 'rb').read()

    monkeypatch.setattr(past_years, 'object_storage', storage)
    monkeypatch.setattr(national_budget_changes, 'get_current_year_urls',
                        lambda: dict(approv_data='approved-url', vaada_data='pending-url'))
    monkeypatch.setattr(national_budget_changes, 'download', download)
    monkeypatch.setattr(national_budget_changes, 'PAST_YEARS', str(tmp_path) + '/')
    monkeypatch.setattr(national_budget_changes, 'FIRST_YEARS', ['2005.xlsx'])
    monkeypatch.setattr(national_budget_changes, 'HEADER_ROWS', {2014: 2})
    monkeypatch.setattr(national_budget_changes, 'OUTPUT', str(tmp_path / 'out'))
    monkeypatch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s/db.sqlite' % tmp_path)
    return current


def test_flow_of_all_the_years(sources, tmp_path):
    run_flow(national_budget_changes)
    package, resource, rows = read_package(tmp_path / 'out')

    assert (package['name'], package['title'], package['revision']) == (
        'national-budget-changes', 'National Budget Amendments', '2026-08-02')
    assert (resource['name'], resource['path']) == ('national-budget-changes', 'data/national-budget-changes.csv')
    fields = {f['name']: f for f in resource['schema']['fields']}
    assert {name: f['type'] for name, f in fields.items()} == CHANGE_FIELDS
    assert [name for name, f in fields.items() if f.get('constraints') == {'required': True}] == ['year', 'budget_code']

    assert [(r['year'], r['budget_code'], r['net_expense_diff'], r['date'], r['pending']) for r in rows] == [
        ('2005', '00201020', '-1234000', '2005-03-04', 'False'),
        ('2014', '00201021', '1500000', '2014-07-08', 'False'),     # Without the total
        ('2026', '00201022', '26000', '2026-07-09', 'False'),       # From our copy
        ('2027', '00201023', '27000', '2027-01-10', 'False'),
        ('2027', '00201024', '28000', '', 'True'),
    ]
    assert rows[1] == dict(
        year='2014', leading_item='20', req_code='7', req_title='בקשה', change_code='', change_title='שינוי',
        change_type_id='', change_type_name='סוג', committee_id='12', budget_code='00201021', budget_title='תכנית',
        net_expense_diff='1500000', gross_expense_diff='0', allocated_income_diff='-1000000', commitment_limit_diff='0',
        personnel_max_diff='0.5', pending='False', date='2014-07-08')
    assert (rows[0]['change_code'], rows[0]['commitment_limit_diff'], rows[0]['personnel_max_diff']) == ('3', '5000', '1.5')

    url = 'sqlite:///%s/db.sqlite' % tmp_path
    table, key = read_table(url, 'raw_budget_changes')
    assert tables(url) == ['raw_budget_changes'] and key == []
    assert [(str(r['year']), r['budget_code'], str(int(r['net_expense_diff'])), str(r['date'] or ''), str(bool(r['pending'])))
            for r in table] == [tuple(r[k] for k in ('year', 'budget_code', 'net_expense_diff', 'date', 'pending'))
                                for r in rows]


def test_flow_fails_on_a_date_in_an_unknown_format(sources):
    sources['approved-url'] = gov_file(2027, ('201023', 'תכנית', '27', 'soon'))
    with pytest.raises(Exception, match='soon'):
        run_flow(national_budget_changes)


# current-year-fixes

def change(year, code, pending=False, **amounts):
    return dict(year=year, budget_code=code, pending=pending, budget_title='x',
                **{name: Decimal(str(amounts.get(name, 0))) for name in AMOUNTS})


def test_flow_of_current_year_fixes(tmp_path, monkeypatch):
    monkeypatch.setattr(current_year_fixes, 'INPUT', write_package(
        tmp_path / 'in', 'national-budget-changes', CHANGE_FIELDS, [
            change(2026, '00201020', net_expense_diff=5, gross_expense_diff=1, personnel_max_diff=0.5),
            change(2025, '00201020', net_expense_diff=100),
            change(2026, '00101010', allocated_income_diff=7, commitment_limit_diff=8),
            change(2026, '00201020', net_expense_diff=-20, personnel_max_diff=1),
            change(2026, '00201020', pending=True, net_expense_diff=1000),
            change(2026, '00301010', pending=True, net_expense_diff=1000),
        ]))
    monkeypatch.setattr(current_year_fixes, 'OUTPUT', str(tmp_path / 'out'))
    run_flow(current_year_fixes)
    _, resource, rows = read_package(tmp_path / 'out')
    assert resource['name'] == 'budget-fixes'
    assert [f['type'] for f in resource['schema']['fields']] == ['integer', 'string'] + ['number'] * 5
    assert rows == [
        dict(year='2026', code='00101010', net='0', gross='0', dedicated='7', commitment_allowance='8', personnel='0'),
        dict(year='2026', code='00201020', net='-15', gross='1', dedicated='0', commitment_allowance='0', personnel='1.5'),
    ]
