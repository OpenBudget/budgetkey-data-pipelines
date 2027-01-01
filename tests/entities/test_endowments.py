from decimal import Decimal

import dataflows as DF
import pytest

from datapackage_pipelines_budgetkey.pipelines.entities.endowments import endowments

ROW = dict(name='Endowment', id='510000001', kind_he='Kind', registration_year=1999, endower='Endower', purpose='Purpose',
           areas_of_activity='a,b', areas_of_activity_secondary='c', endowment_size=10.5, last_report_year=2020,
           management_method='Internal', real_estate_properties=1, other_properties=0, trustees=3)


def process(*rows):
    return DF.Flow([dict(r) for r in rows], endowments.endowments()).results()[0][0]


def test_types():
    row, = process(ROW)
    assert row == dict(ROW, areas_of_activity=['a', 'b'], areas_of_activity_secondary=['c'], endowment_size=Decimal('10.5'),
                       kind='endowment')


def test_missing_values():
    _, row = process(ROW, dict.fromkeys(ROW))
    assert (row.pop('areas_of_activity'), row.pop('areas_of_activity_secondary'), row.pop('kind')) == ([], [], 'endowment')
    assert set(row.values()) == {None}


def test_values_of_the_wrong_type_fail():
    # A number as an id would lose its leading zeros
    for wrong in (dict(id=510000001), dict(registration_year='unknown'), dict(endowment_size='1,000')):
        with pytest.raises(Exception, match='ROW'):
            process(ROW, dict(ROW, **wrong))


def test_flow(run_flow, excel, monkeypatch):
    monkeypatch.setattr(endowments, 'INPUT', excel([ROW, dict(ROW, id='510000002', registration_year=None, areas_of_activity=None)]))
    package, data, columns, table = run_flow(endowments, 'endowments')
    assert package['name'] == 'endowments-registry'
    resource, = package['resources']
    assert resource['name'] == 'endowments'
    fields = {f['name']: f for f in resource['schema']['fields']}
    assert list(fields) == list(ROW) + ['kind']
    assert fields['areas_of_activity'] == {'name': 'areas_of_activity', 'type': 'array', 'format': 'default', 'es:itemType': 'string'}
    assert data[1:] == [
        'Endowment,510000001,Kind,1999,Endower,Purpose,"[""a"", ""b""]","[""c""]",10.5,2020,Internal,1,0,3,endowment',
        'Endowment,510000002,Kind,,Endower,Purpose,[],"[""c""]",10.5,2020,Internal,1,0,3,endowment']
    integers = ('registration_year', 'last_report_year', 'real_estate_properties', 'other_properties', 'trustees')
    assert columns == [(f, 'INTEGER' if f in integers else 'FLOAT' if f == 'endowment_size' else 'TEXT', False) for f in fields]
    assert table == [
        ('Endowment', '510000001', 'Kind', 1999, 'Endower', 'Purpose', '["a", "b"]', '["c"]', 10.5, 2020, 'Internal', 1, 0, 3, 'endowment'),
        ('Endowment', '510000002', 'Kind', None, 'Endower', 'Purpose', '[]', '["c"]', 10.5, 2020, 'Internal', 1, 0, 3, 'endowment')]
