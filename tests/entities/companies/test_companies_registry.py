import csv
import json

import pytest

from datapackage_pipelines_budgetkey.pipelines.entities.companies.registrar import company_details, read_companies
from datapackage_pipelines_budgetkey.processors import data_gov_il_resource
from tests.flow_output import run_flow, table

COMPANY = {
    'מספר חברה': '510000001', 'שם חברה': 'חברה לדוגמה', 'שם באנגלית': 'EXAMPLE', 'סוג תאגיד': 'ישראלית חברה פרטית',
    'סטטוס חברה': 'פעילה', 'תאור חברה': '', 'מטרת החברה': 'לעסוק', 'תאריך התאגדות': '31/01/2020', 'חברה ממשלתית': 'לא',
    'מגבלות': 'מוגבלת', 'מפרה': '', 'שנה אחרונה של דוח שנתי (שהוגש)': '2024', 'שם עיר': 'חיפה', 'שם רחוב': 'הרצל',
    'מספר בית': '1', 'מיקוד': '1234567', 'ת.ד.': '', 'מדינה': 'ישראל', 'אצל': '', 'תת סטטוס': '', 'קוד ישוב': '4000',
}
FIELDS = [
    ('id', 'string'), ('company_name', 'string'), ('company_name_eng', 'string'), ('company_type', 'string'),
    ('company_status', 'string'), ('company_description', 'string'), ('company_goal', 'string'),
    ('company_registration_date', 'date'), ('company_is_government', 'boolean'), ('company_limit', 'string'),
    ('company_is_mafera', 'boolean'), ('company_last_report_year', 'integer'), ('company_city', 'string'),
    ('company_street', 'string'), ('company_street_number', 'string'), ('company_postal_code', 'string'),
    ('company_pob', 'string'), ('company_country', 'string'), ('company_located_at', 'string'), ('company_sub_status', 'string'),
]


def company(number, **fields):
    return dict(COMPANY, **{'מספר חברה': number}, **fields)


@pytest.fixture
def scrape(monkeypatch, tmp_path):
    def run(*companies):
        path = str(tmp_path / 'download.csv')
        with open(path, 'w', newline='', encoding='utf-8-sig') as f:
            writer = csv.DictWriter(f, list(COMPANY))
            writer.writeheader()
            writer.writerows(companies)
        asked = []
        with monkeypatch.context() as patch:
            patch.setattr(data_gov_il_resource, 'get_resource_by_id', lambda *args: asked.append(args) or ('https://source', path))
            patch.setattr(read_companies, 'OUTPUT', str(tmp_path / 'scraper'))
            patch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s' % (tmp_path / 'db.sqlite'))
            output = run_flow(read_companies.flow(), tmp_path / 'scraper', patch)
        assert asked == [('ica_companies', 'f004176c-b85f-4542-8901-7b3176f9a054')]
        return output
    return run


@pytest.fixture
def details(monkeypatch, tmp_path):
    def run():
        monkeypatch.setattr(company_details, 'INPUT', str(tmp_path / 'scraper/datapackage.json'))
        monkeypatch.setattr(company_details, 'OUTPUT', str(tmp_path / 'details'))
        return run_flow(company_details.flow(), tmp_path / 'details', monkeypatch)
    return run


def check_booleans(resource):
    """entities/all copies all the attributes to the search index"""
    booleans = [f for f in resource['schema']['fields'] if f['type'] == 'boolean']
    assert [f['name'] for f in booleans] == ['company_is_government', 'company_is_mafera']
    assert not any('trueValues' in f or 'falseValues' in f for f in booleans)


def test_scraper_flow(scrape, tmp_path):
    output = scrape(company('510000001', **{'שם חברה': ' ה~כלבו~ ', 'חברה ממשלתית': 'כן', 'מפרה': 'מפרה'}),
                    company('510000002', **{'ת.ד.': '77', 'מיקוד': '', 'מפרה': 'התראה'}))
    assert (output.package['name'], output.package['title']) == ('company-registry', 'חברות פעילות מתוך רשם החברות')
    assert output.package['sources'] == [dict(title='ica_companies/None', path='https://source')]
    assert (output.resource['name'], output.resource['path']) == ('company-details', 'data/company-details.csv')
    assert 'dpp:streaming' not in output.resource
    fields = output.resource['schema']['fields']
    assert sorted((f['name'], f['type']) for f in fields) == sorted(FIELDS)
    assert output.resource['schema']['primaryKey'] == ['id']
    check_booleans(output.resource)
    a, b = output.rows
    assert (a['id'], a['company_name'], a['company_registration_date']) == ('510000001', 'ה״כלבו״', '2020-01-31')
    assert (a['company_is_government'], a['company_is_mafera'], a['company_pob'], a['company_postal_code']) == ('True', 'True', '', '1234567')
    assert (b['company_is_government'], b['company_is_mafera'], b['company_pob'], b['company_postal_code']) == ('False', 'True', '77', '')
    rows, key = table(tmp_path / 'db.sqlite', 'company_details')
    assert key == ['id']
    assert [(r['id'], r['company_name'], r['company_is_government'], r['company_last_report_year'], r['company_pob']) for r in rows] == [
        ('510000001', 'ה״כלבו״', 1, 2024, None), ('510000002', 'חברה לדוגמה', 0, 2024, '77')]
    assert output.written == ['table', 'file']


def test_missing_values_and_text_in_columns_of_numbers(scrape):
    output = scrape(company('510000001'), company('510000002', **{
        'תאריך התאגדות': '', 'חברה ממשלתית': '', 'שנה אחרונה של דוח שנתי (שהוגש)': '', 'מספר בית': '12א', 'מיקוד': '01234', 'ת.ד.': '7/3'}))
    row = output.rows[1]
    assert (row['company_registration_date'], row['company_is_government'], row['company_last_report_year']) == ('', '', '')
    assert (row['company_street_number'], row['company_postal_code'], row['company_pob']) == ('12א', '01234', '7/3')


def test_a_scrape_that_fails_keeps_the_previous_table(scrape, tmp_path):
    scrape(company('510000001'))
    with pytest.raises(Exception):
        scrape(company('510000002'), company('510000003', **{'חברה ממשלתית': 'אולי'}))
    assert [row['id'] for row in table(tmp_path / 'db.sqlite', 'company_details')[0]] == ['510000001']


@pytest.mark.parametrize('address,lines', [
    (dict(street='הרצל', street_number='1', city='חיפה', pob='77', postal_code='123'), ['הרצל 1, חיפה']),
    (dict(street='הרצל', city='חיפה', pob='77', postal_code='123'), ['ת.ד.77 חיפה 123']),
    (dict(street_number='1', city='חיפה', pob='77', postal_code='123'), ['ת.ד.77 חיפה 123']),
    (dict(street='הרצל', street_number='1', pob='77', postal_code='123'), []),
    (dict(street='הרצל', city='חיפה', pob='77'), []),
    (dict(city='חיפה', postal_code='123'), []),
    (dict(country='ישראל'), []),
    (dict(country='צרפת', located_at='כהן'), ['צרפת', 'אצל: כהן']),
    (dict(street='הרצל', street_number='1', city='חיפה', country='צרפת', located_at='כהן'), ['הרצל 1, חיפה', 'צרפת', 'אצל: כהן']),
    ({}, []),
])
def test_address_lines(address, lines):
    row = {name: address.get(name[len('company_'):]) for name, _ in FIELDS}
    assert company_details.address_lines(row) == lines


def test_details_flow(scrape, details):
    scraped = scrape(company('510000001', **{'אצל': 'כהן'}), company('510000002', **{'שם רחוב': '', 'שנה אחרונה של דוח שנתי (שהוגש)': ''}))
    output = details()
    assert (output.package['name'], output.package['title']) == (
        'company-details', 'נתונים פומביים על חברות המופיעים באתר רשם החברות')
    assert (output.resource['name'], output.resource['path']) == ('company-details', 'data/company-details.csv')
    assert 'dpp:streaming' not in output.resource
    fields = output.resource['schema']['fields']
    assert fields[:-1] == scraped.resource['schema']['fields']
    assert fields[-1] == {'name': 'company_address_lines', 'type': 'array', 'format': 'default', 'es:itemType': 'string'}
    assert output.resource['schema']['primaryKey'] == ['id']
    check_booleans(output.resource)
    assert [json.loads(row.pop('company_address_lines')) for row in output.rows] == [['הרצל 1, חיפה', 'אצל: כהן'], []]
    assert output.rows == scraped.rows
    assert output.written == ['file']
