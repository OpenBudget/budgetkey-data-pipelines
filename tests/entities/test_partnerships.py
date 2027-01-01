import datetime

import dataflows as DF
import pytest

from datapackage_pipelines_budgetkey.pipelines.entities.partnerships import partnerships

ROW = dict(id=540000001, name='Partnership', name_en='LP', partnership_type='Limited', partnership_status='Registered',
           partnership_registration_date='31/12/2001', partnership_city='City', partnership_street='Street',
           partnership_house_number=5, partnership_zipcode=1234567, partnership_pob=70, partnership_country='Israel',
           partnership_located_at='Someone')


def process(*rows):
    return DF.Flow([dict(r) for r in rows], partnerships.partnerships()).results()[0][0]


def test_types():
    row, = process(ROW)
    assert row == dict(ROW, id='540000001', partnership_registration_date=datetime.date(2001, 12, 31), partnership_house_number='5',
                       partnership_zipcode='1234567', partnership_pob='70', kind_he='שותפות', kind='partnership')


def test_missing_values():
    # These fields get the text 'None', which is how they've always been published
    texts = {'id', 'name_en', 'partnership_street', 'partnership_house_number', 'partnership_zipcode', 'partnership_pob',
             'partnership_located_at'}
    _, row = process(ROW, dict.fromkeys(ROW))
    assert (row.pop('kind_he'), row.pop('kind')) == ('שותפות', 'partnership')
    assert row == {k: 'None' if k in texts else None for k in ROW}


def test_values_of_the_wrong_type_fail():
    for wrong in (dict(partnership_registration_date='2001-12-31'), dict(partnership_city=5)):
        with pytest.raises(Exception, match='ROW'):
            process(ROW, dict(ROW, **wrong))


def test_flow(run_flow, excel, monkeypatch):
    monkeypatch.setattr(partnerships, 'INPUT', excel([ROW, dict(ROW, name=None, name_en=None)]))
    package, data, columns, table = run_flow(partnerships, 'partnerships')
    assert package['name'] == 'partnerships-registry'
    resource, = package['resources']
    assert resource['name'] == 'partnerships'
    assert [f['name'] for f in resource['schema']['fields']] == list(ROW) + ['kind_he', 'kind']
    assert data[1:] == [
        '540000001,Partnership,LP,Limited,Registered,2001-12-31,City,Street,5,1234567,70,Israel,Someone,שותפות,partnership',
        '540000001,,None,Limited,Registered,2001-12-31,City,Street,5,1234567,70,Israel,Someone,שותפות,partnership']
    assert columns == [(f['name'], 'DATE' if f['type'] == 'date' else 'TEXT', False) for f in resource['schema']['fields']]
    rest = ('Limited', 'Registered', '2001-12-31', 'City', 'Street', '5', '1234567', '70', 'Israel', 'Someone', 'שותפות', 'partnership')
    assert table == [('540000001', 'Partnership', 'LP') + rest, ('540000001', None, 'None') + rest]
