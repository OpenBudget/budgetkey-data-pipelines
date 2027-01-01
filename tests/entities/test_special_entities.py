import dataflows as DF
import pytest

from datapackage_pipelines_budgetkey.pipelines.entities.special import special_entities

ROW = dict(kind='municipality', name='Town', id='500000001', street='Street', house_number='1', city='City', zipcode='12345')


def process(*rows):
    return DF.Flow(special_entities.special_entities(iter(rows))).results()[0][0]


def test_hebrew_name_of_the_kind():
    assert process(ROW) == [dict(ROW, kind_he='רשות מקומית')]


def test_every_kind_that_is_scraped_has_a_hebrew_name():
    assert set(special_entities.slugs.values()) == set(special_entities.KINDS)


def test_unknown_kind_fails():
    with pytest.raises(Exception, match='other'):
        process(dict(ROW, kind='other'))


def test_flow(run_flow, monkeypatch):
    # An empty cell, and a row with fewer cells
    rows = [ROW, dict(ROW, id='500000002', street=''), dict(kind='gamach', name='Fund', id='500000003')]
    monkeypatch.setattr(special_entities, 'scrape', lambda: iter(rows))
    package, data, table = run_flow(special_entities, 'special_entities')
    assert package['name'] == 'special-entities-registry'
    resource, = package['resources']
    assert (resource['name'], resource['path']) == ('special-entities', 'data/special-entities.csv')
    assert 'dpp:streaming' not in resource
    assert data == [
        'kind,name,id,street,house_number,city,zipcode,kind_he',
        'municipality,Town,500000001,Street,1,City,12345,רשות מקומית',
        'municipality,Town,500000002,,1,City,12345,רשות מקומית',
        'gamach,Fund,500000003,,,,,גמילות חסדים']
    assert table[1:] == [
        ('municipality', 'Town', '500000002', None, '1', 'City', '12345', 'רשות מקומית'),
        ('gamach', 'Fund', '500000003', None, None, None, None, 'גמילות חסדים')]
