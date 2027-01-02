import os

import pytest
import yaml

from datapackage_pipelines_budgetkey.pipelines.supports import all_supports
from .chain_helpers import attributes, read_package, write_package


def scraped(**values):
    """A row of the scraper's files, where all the values are strings"""
    return dict({
        'שנת בקשה': '2019', 'משרד': 'משרד א', 'סוג בקשה': 'הקצבות', 'שנת תשלום': '2020',
        'תקנה (ZCMMT_ITM) - מפתח': '20670142', 'תקנה (ZZTXT40)': 'תמיכה', 'מגיש': 'עמותה לדוגמה',
        'תקנה (ZCMMT_ITM)': 'לא בשימוש', 'מספר מזהה': '1', 'סכום מאושר': '5000.50', 'סכום תשלום': '10',
        'סכום מקדמות': '0', 'סה"כ': '10',
    }, **values)


def run(tmp_path, monkeypatch, years):
    for year, rows in years.items():
        write_package(tmp_path / ('yearly-%d' % year), rows)
    monkeypatch.setattr(all_supports, 'YEARS', sorted(years))
    monkeypatch.setattr(all_supports, 'INPUT', str(tmp_path / 'yearly-{year}' / 'datapackage.json'))
    monkeypatch.setattr(all_supports, 'OUTPUT', str(tmp_path / 'output'))
    package, _ = all_supports.flow().process()
    return package.descriptor, *read_package(tmp_path / 'output')


def test_the_pipeline_from_end_to_end(tmp_path, monkeypatch):
    renamed = scraped(**{'שנת בקשה': '2020'})
    renamed['תקנה - מפתח'] = renamed.pop('תקנה (ZCMMT_ITM) - מפתח')
    renamed['ZZTXT40'] = renamed.pop('תקנה (ZZTXT40)')
    in_flow, written, rows = run(tmp_path, monkeypatch, {
        2018: [scraped(**{'שנת בקשה': '2018'})],
        2019: [scraped(**{'שנת תשלום': 'אינו מוקצה', 'סכום תשלום': None, 'סכום מקדמות': None, 'סה"כ': None}),
               scraped(**{'תקנה (ZCMMT_ITM) - מפתח': 'אינו מוקצה', 'תקנה (ZZTXT40)': ' שתי   מילים '})],
        2020: [renamed],
    })
    expected = dict(
        year_requested='2018', supporting_ministry='משרד א', request_type='הקצבות', year_paid='2020',
        budget_code='0020670142', support_title='תמיכה', recipient='עמותה לדוגמה', recipient_entity_id='1',
        amount_approved='5000.50', amount_paid='10', amount_advance='0', amount_total='10')
    assert rows == [
        expected,
        dict(expected, year_requested='2019', year_paid='', amount_paid='', amount_advance='', amount_total=''),
        dict(expected, year_requested='2019', budget_code='0099999999', support_title='שתי מילים'),
        dict(expected, year_requested='2020'),
    ]

    assert (written['name'], written['title'], written['revision']) \
        == ('all-supports', 'כלל נתוני התמיכות מאתר התמיכות הממשלתי', '2026-01-1')
    resource, = written['resources']
    assert (resource['name'], resource['path']) == ('supports', 'data/supports.csv')
    assert {f['name']: f['type'] for f in resource['schema']['fields'] if f['type'] != 'string'} == dict(
        year_requested='integer', year_paid='integer', amount_approved='number', amount_paid='number',
        amount_advance='number', amount_total='number')
    assert {name: values for name, values in attributes(written).items() if values} == dict(
        request_type={'es:keyword': True},
        budget_code={'es:keyword': True, 'constraints': {'required': True, 'minLength': 10}})
    assert in_flow['resources'][0]['dpp:streaming'] is True     # Without it, dpp fails


def test_fails_when_a_year_is_missing(tmp_path, monkeypatch):
    write_package(tmp_path / 'yearly-2018', [scraped()])
    monkeypatch.setattr(all_supports, 'YEARS', [2018, 2019])
    monkeypatch.setattr(all_supports, 'INPUT', str(tmp_path / 'yearly-{year}' / 'datapackage.json'))
    monkeypatch.setattr(all_supports, 'OUTPUT', str(tmp_path / 'output'))
    with pytest.raises(Exception, match='yearly-2019'):
        all_supports.flow().process()
    assert not (tmp_path / 'output' / 'datapackage.json').exists()


def test_fails_on_an_amount_that_is_not_a_number(tmp_path, monkeypatch):
    with pytest.raises(Exception, match='amount_approved'):
        run(tmp_path, monkeypatch, {2018: [scraped(**{'סכום מאושר': 'הרבה'})]})


def test_the_years_are_those_of_the_scraper():
    with open(os.path.join(os.path.dirname(all_supports.__file__), 'pipeline-spec.yaml')) as f:
        spec = yaml.safe_load(f)
    scraped_years = [int(year) for name in ('supports-old', 'supports-latest')
                     for year in spec[name]['pipeline'][0]['parameters']['year'].split(',')]
    assert list(all_supports.YEARS) == scraped_years
