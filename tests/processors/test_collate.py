import json
from datetime import date, datetime
from decimal import Decimal

import dataflows as DF
import pytest

from datapackage_pipelines_budgetkey.processors.collate import collate


def rows():
    return [
        dict(kind='a', amount=Decimal('1.5'), day=date(2026, 3, 1), time=datetime(2026, 3, 1, 10, 0), title='x'),
        dict(kind='b', amount=None, day=None, time=None, title=None),
    ]


def test_everything_but_the_key_is_in_the_new_field():
    results, package, _ = DF.Flow(rows(), collate(['kind'], 'details')).results()
    # Numbers and dates become what JSON has
    assert results[0] == [
        dict(kind='a', details=dict(amount=1.5, day='2026-03-01', time='2026-03-01T10:00:00', title='x')),
        dict(kind='b', details=dict(amount=None, day=None, time=None, title=None)),
    ]
    assert type(results[0][0]['details']['amount']) is float


def test_schema():
    _, package, _ = DF.Flow(
        rows(),
        DF.update_resource(-1, name='reports'),
        DF.set_type('title', **{'es:title': True}),
        DF.set_primary_key(['kind']),
        collate(['kind'], 'details', resource='reports'),
    ).results()
    schema = package.descriptor['resources'][0]['schema']
    assert [(f['name'], f['type']) for f in schema['fields']] == [('kind', 'string'), ('details', 'object')]
    assert schema['primaryKey'] == ['kind']
    inner = schema['fields'][1]['es:schema']['fields']
    assert [f['name'] for f in inner] == ['amount', 'day', 'time', 'title']
    assert inner[3]['es:title'] is True
    assert package.descriptor['collated-schema:reports:details'] == dict(fields=inner)


def test_other_resources_stay_as_they_are():
    results, package, _ = DF.Flow(rows(), rows(), collate(['kind'], 'details', resource='res_2')).results()
    assert results[0] == rows()
    assert list(results[1][0]) == ['kind', 'details']
    assert [len(r.schema.fields) for r in package.resources] == [5, 2]
    assert [k for k in package.descriptor if k.startswith('collated-schema')] == ['collated-schema:res_2:details']


def test_all_the_resources_by_default():
    results, package, _ = DF.Flow(rows(), rows(), collate(['kind'], 'details')).results()
    assert [list(r[0]) for r in results] == [['kind', 'details']] * 2
    assert [len(r.schema.fields) for r in package.resources] == [2, 2]


def test_the_key_must_be_a_list():
    with pytest.raises(AssertionError):
        collate('kind', 'details')


def test_inside_lists_amounts_and_dates_stay_as_they_are():
    payments = [dict(executed=Decimal('1.5'), day=date(2026, 3, 1))]
    results, _, _ = DF.Flow([dict(id=1, payments=payments)], collate(['id'], 'details')).results()
    assert results[0] == [dict(id=1, details=dict(payments=payments))]
    assert type(results[0][0]['details']['payments'][0]['executed']) is Decimal


def test_written_file(tmp_path):
    DF.Flow(rows(), DF.update_resource(-1, name='reports'), collate(['kind'], 'details'),
            DF.dump_to_path(str(tmp_path))).process()
    results, package, _ = DF.Flow(DF.load(str(tmp_path / 'datapackage.json'))).results()
    assert results[0][0]['details'] == dict(amount=1.5, day='2026-03-01', time='2026-03-01T10:00:00', title='x')
    descriptor = json.loads((tmp_path / 'datapackage.json').read_text())
    assert [f['name'] for f in descriptor['collated-schema:reports:details']['fields']] == ['amount', 'day', 'time', 'title']
