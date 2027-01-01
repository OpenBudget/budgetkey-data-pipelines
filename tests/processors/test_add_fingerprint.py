"""The step that other pipelines use. The matching itself is tested in test_fingerprint.py"""
from datetime import date
from decimal import Decimal

import dataflows as DF
import pytest
from sqlalchemy import create_engine, text

from datapackage_pipelines_budgetkey.processors import fingerprint as fingerprint_processor
from datapackage_pipelines_budgetkey.processors.fingerprint import add_fingerprint


def run(*steps):
    rows, package, _ = DF.Flow(*steps).results()
    return rows, [r['schema']['fields'] for r in package.descriptor['resources']]


def without_format(fields):
    return [{k: v for k, v in f.items() if k != 'format'} for f in fields]


@pytest.fixture
def entities(tmp_path, monkeypatch):
    db = 'sqlite:///%s' % (tmp_path / 'entities.db')
    with create_engine(db).begin() as conn:
        conn.execute(text('create table entity_fingerprints (id text, name text, kind text, fingerprint text)'))
        conn.execute(text("insert into entity_fingerprints values ('1', 'טל בעמ', 'company', 'טל'), "
                          "('2', 'עיריית רמת גן', 'municipality', 'גן רמת')"))
    monkeypatch.setenv('DPP_DB_ENGINE', db)
    monkeypatch.setattr(fingerprint_processor, 'ids', {})
    monkeypatch.setattr(fingerprint_processor, 'fps', {})


def test_fingerprint_field():
    rows, fields = run([dict(name='טל בעמ'), dict(name='טל')], add_fingerprint('res_1', 'name', target_field='fp'))
    assert rows[0] == [dict(name='טל בעמ', fp='טל'), dict(name='טל', fp='טל')]
    assert without_format(fields[0][1:]) == [{'name': 'fp', 'type': 'string', 'es:index': False}]


def test_unique_fingerprints():
    rows, _ = run([dict(name='טל בעמ'), dict(name='טל')],
                  add_fingerprint('res_1', 'name', target_field='fp', unique_fingerprints=True))
    assert [row['fp'] for row in rows[0]] == ['טל', None]


def test_entity_fields(entities):
    rows, fields = run(
        [dict(name='טל', number='2'), dict(name='טל', number=None), dict(name='אחר', number='3')],
        add_fingerprint('res_1', 'name', source_id_field='number'))
    assert [(r['entity_id'], r['entity_name'], r['entity_kind']) for r in rows[0]] == [
        ('2', 'עיריית רמת גן', 'municipality'), ('1', 'טל בעמ', 'company'), (None, None, None)]
    assert without_format(fields[0][2:]) == [
        {'name': 'entity_id', 'type': 'string', 'es:keyword': True},
        {'name': 'entity_name', 'type': 'string'},
        {'name': 'entity_kind', 'type': 'string', 'es:keyword': True},
    ]


def test_written_file_and_table(entities, tmp_path):
    """Amounts and dates inside lists reach the table, which is written first"""
    db = 'sqlite:///%s' % (tmp_path / 'out.db')
    payments = [dict(executed=Decimal('1.5'), day=date(2026, 3, 1))]
    DF.Flow([dict(name='טל', number=None, payments=payments)], DF.update_resource(-1, name='supports'),
            add_fingerprint('supports', 'name', source_id_field='number'),
            DF.dump_to_sql(dict(supports={'resource-name': 'supports'}), engine=db),
            DF.dump_to_path(str(tmp_path / 'out'))).process()
    with create_engine(db).connect() as conn:
        row = conn.execute(text('select entity_id, entity_name, payments from supports')).fetchall()
    assert [tuple(r) for r in row] == [('1', 'טל בעמ', '[{"executed": 1.5, "day": "2026-03-01"}]')]
    rows, package, _ = DF.Flow(DF.load(str(tmp_path / 'out/datapackage.json'))).results()
    assert rows[0][0]['entity_id'] == '1'
    assert package.resources[0].schema.get_field('entity_id').descriptor['es:keyword'] is True


def test_without_an_id_field_only_the_name_is_used(entities):
    rows, _ = run([dict(name='טל', number='2')], add_fingerprint('res_1', 'name'))
    assert rows[0][0]['entity_id'] == '1'


def test_other_resources_stay_as_they_are():
    rows, fields = run([dict(name='טל')], [dict(name='טל')], add_fingerprint('res_2', 'name', target_field='fp'))
    assert rows == [[dict(name='טל')], [dict(name='טל', fp='טל')]]
    assert [len(f) for f in fields] == [1, 2]


def test_a_missing_resource_is_an_error():
    with pytest.raises(Exception):
        run([dict(name='טל')], add_fingerprint('other', 'name', target_field='fp'))
