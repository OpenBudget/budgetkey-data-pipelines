"""The three flows from end to end: from the table of associations, through the two reports, to the file of the index"""
import csv
import json
import sqlite3
from decimal import Decimal

import pytest

from datapackage_pipelines_budgetkey.pipelines.reports import all_reports
from datapackage_pipelines_budgetkey.pipelines.reports.ngos import ngo_activity_report, ngo_district_report

YES, NO = 'יש אישור', 'אין אישור'
TABLE = '''create table guidestar_processed (
    id TEXT, association_field_of_activity TEXT, association_field_of_activity_display TEXT,
    association_primary_field_of_activity TEXT, association_activity_region_districts JSONB,
    association_yearly_turnover NUMERIC, association_num_of_employees NUMERIC, association_num_of_volunteers NUMERIC,
    association_status_active BOOLEAN, association_proper_management TEXT, association_has_article_46 TEXT,
    association_is_new_org BOOLEAN)'''
ASSOCIATIONS = [
    ('580000001', 'ספורט', 'הספורט', 'פנאי', ['חיפה', 'הצפון'], '100.25', '2', None, True, YES, YES, False),
    ('580000002', 'ספורט', 'הספורט', 'פנאי', ['חיפה'], '50.5', None, None, True, NO, NO, True),
    ('580000003', 'דת', 'הדת', 'דת', [], None, None, '7', True, YES, NO, False),
    ('580000004', 'דת', 'הדת', 'דת', ['ירושלים'], '9', '9', '9', False, YES, YES, True),
]


@pytest.fixture
def folder(tmp_path, monkeypatch):
    """The made-up table, in an SQLite that returns lists, decimals and booleans, like production's Postgres"""
    monkeypatch.setitem(sqlite3.converters, 'JSONB', json.loads)
    monkeypatch.setitem(sqlite3.converters, 'NUMERIC', lambda value: Decimal(value.decode()))
    monkeypatch.setitem(sqlite3.converters, 'BOOLEAN', lambda value: value == b'1')
    with sqlite3.connect(tmp_path / 'db.sqlite') as db:
        db.execute(TABLE)
        db.executemany('insert into guidestar_processed values (%s)' % ', '.join('?' * 12),
                       [[json.dumps(v) if isinstance(v, list) else v for v in row] for row in ASSOCIATIONS])
    monkeypatch.setenv('DPP_DB_ENGINE',
                       'sqlite:///%s?detect_types=%d' % (tmp_path / 'db.sqlite', sqlite3.PARSE_DECLTYPES))

    monkeypatch.setattr(ngo_activity_report, 'OUTPUT', str(tmp_path / 'ngo-activity'))
    monkeypatch.setattr(ngo_district_report, 'OUTPUT', str(tmp_path / 'ngo-districts'))
    monkeypatch.setattr(all_reports, 'ACTIVITIES', str(tmp_path / 'ngo-activity' / 'datapackage.json'))
    monkeypatch.setattr(all_reports, 'DISTRICTS', str(tmp_path / 'ngo-districts' / 'datapackage.json'))
    monkeypatch.setattr(all_reports, 'OUTPUT', str(tmp_path / 'all'))
    return tmp_path


def run(module, out, structured):
    """Runs the flow, and returns the package, the resource and the rows that it wrote"""
    package, _ = module.flow().process()
    # dpp fails without this mark on the last resource, and it shouldn't be in the file
    assert package.descriptor['resources'][-1]['dpp:streaming'] is True
    written = json.loads((out / 'datapackage.json').read_text(encoding='utf-8'))
    resource, = written['resources']
    assert 'dpp:streaming' not in resource
    with open(out / resource['path'], newline='', encoding='utf-8') as f:
        rows = list(csv.DictReader(f))
    assert written['count_of_rows'] == len(rows)
    return written, resource, [dict(row, **{structured: json.loads(row[structured])}) for row in rows]


def test_activity_report(folder):
    package, resource, rows = run(ngo_activity_report, folder / 'ngo-activity', 'report')
    assert (package['name'], resource['name'], resource['path']) == (
        'ngo-activity-report', 'ngo-activity-report', 'data/ngo-activity-report.csv')
    assert [(field['name'], field['type']) for field in resource['schema']['fields']] == [
        ('field_of_activity', 'string'), ('primary_field_of_activity', 'string'),
        ('field_of_activity_display', 'string'), ('report', 'object'), ('key', 'string'), ('title', 'string'),
        ('kind', 'any')]
    religion, sport = rows

    def numbers(districts, amount, **more):
        return dict(dict(
            association_activity_region_districts=districts, total_amount=amount, association_num_of_employees=None,
            association_num_of_volunteers=None, yearly_turnover_median_in_field=None,
            yearly_turnover_total_in_field=None), **more)

    assert sport == dict(
        field_of_activity='ספורט', primary_field_of_activity='פנאי', field_of_activity_display='הספורט',
        key='ngo-activity-report/ספורט', title='ארגונים הפעילים בתחום הספורט', kind='fieldofactivity',
        report=dict(
            has_article_46=numbers([['חיפה', 1], ['הצפון', 1]], 1),
            is_new_org=numbers([['חיפה', 1]], 1),
            proper_management=numbers([['חיפה', 1], ['הצפון', 1]], 1),
            total=numbers([['חיפה', 2], ['הצפון', 1]], 2, association_num_of_employees=2.0,
                          yearly_turnover_median_in_field=75.375, yearly_turnover_total_in_field=150.75)))
    assert religion['key'] == 'ngo-activity-report/דת'
    assert religion['report'] == dict(     # Without the inactive one
        proper_management=numbers([], 1), total=numbers([], 1, association_num_of_volunteers=7.0))


def test_district_report(folder):
    package, resource, rows = run(ngo_district_report, folder / 'ngo-districts', 'report')
    assert (package['name'], resource['name'], resource['path']) == (
        'ngo-district-report', 'ngo-district-report', 'data/ngo-district-report.csv')
    assert [(field['name'], field['type']) for field in resource['schema']['fields']] == [
        ('district', 'string'), ('report', 'object'), ('key', 'string'), ('title', 'string'), ('kind', 'any')]
    one = dict(activities=[['ספורט', 1]], count=1)
    assert rows == [
        dict(district='הצפון', key='ngo-district-report/הצפון', title='ארגונים הפעילים במחוז הצפון', kind='district',
             report=dict(has_article_46=one, proper_management=one, total=one)),
        dict(district='חיפה', key='ngo-district-report/חיפה', title='ארגונים הפעילים במחוז חיפה', kind='district',
             report=dict(has_article_46=one, proper_management=one, total=dict(activities=[['ספורט', 2]], count=2))),
    ]


def test_from_the_table_to_the_file_of_the_index(folder):
    _, _, activities = run(ngo_activity_report, folder / 'ngo-activity', 'report')
    _, _, districts = run(ngo_district_report, folder / 'ngo-districts', 'report')
    package, resource, rows = run(all_reports, folder / 'all', 'details')

    assert [(row['key'], row['kind'], row['score']) for row in rows] == [
        ('ngo-district-report/הצפון', 'district', '11'), ('ngo-district-report/חיפה', 'district', '12'),
        ('ngo-activity-report/דת', 'fieldofactivity', '11'), ('ngo-activity-report/ספורט', 'fieldofactivity', '12')]
    for row, source in zip(rows, districts + activities):
        assert row['title'] == source['title']
        assert row['details'] == {k: v for k, v in source.items() if k not in ('key', 'kind', 'title')}

    # What the indexer needs: the resource by its name, the key, and the attributes of the fields
    assert (package['name'], resource['name'], resource['path']) == ('all-reports', 'reports', 'data/reports.csv')
    assert resource['schema']['primaryKey'] == ['key']
    assert [(field['name'], field['type'], {k: v for k, v in field.items() if k.startswith('es:')})
            for field in resource['schema']['fields']] == [
        ('key', 'string', {'es:keyword': True}), ('title', 'string', {'es:title': True}),
        ('kind', 'string', {'es:keyword': True}), ('details', 'object', {'es:schema': {}, 'es:index': False}),
        ('score', 'number', {'es:score-column': True})]
    assert {key for key in package if key.startswith('collated-schema')} == {
        'collated-schema:ngo-activity-report:details', 'collated-schema:ngo-district-report:details'}
