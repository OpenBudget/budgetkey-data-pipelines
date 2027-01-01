"""The step that other pipelines use. The matching itself is tested in test_fingerprint.py"""
from datetime import date
from decimal import Decimal

import dataflows as DF
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine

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


def test_fingerprint_field():
    rows, fields = run([dict(name='טל בעמ'), dict(name='טל')], add_fingerprint('res_1', 'name', target_field='fp'))
    assert rows[0] == [dict(name='טל בעמ', fp='טל'), dict(name='טל', fp='טל')]
    assert without_format(fields[0][1:]) == [{'name': 'fp', 'type': 'string', 'es:index': False}]


def test_unique_fingerprints():
    rows, _ = run([dict(name='טל בעמ'), dict(name='טל')],
                  add_fingerprint('res_1', 'name', target_field='fp', unique_fingerprints=True))
    assert [row['fp'] for row in rows[0]] == ['טל', None]


def test_a_missing_name():
    rows, _ = run([dict(name='טל'), dict(name=None)], add_fingerprint('res_1', 'name', target_field='fp'))
    assert rows[0][1] == dict(name=None, fp='<empty>')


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


@pytest.fixture
def queries():
    """The value that each query looked for"""
    values = []

    def listener(conn, cursor, statement, parameters, *_):
        if 'from entity_fingerprints' in statement:
            values.append(statement.split("'")[1] if not parameters else parameters[0])

    event.listen(Engine, 'before_cursor_execute', listener)
    yield values
    event.remove(Engine, 'before_cursor_execute', listener)


def test_an_entity_that_was_found_is_not_looked_up_again(entities, queries):
    rows, _ = run([dict(name='טל', number='2'), dict(name='טל', number='2'), dict(name='טל', number=None),
                   dict(name='טל', number=''), dict(name='אחר', number=None), dict(name='אחר', number=None)],
                  add_fingerprint('res_1', 'name', source_id_field='number'))
    assert [row['entity_id'] for row in rows[0]] == ['2', '2', '1', '1', None, None]
    assert queries == ['2', 'טל', 'אחר', 'אחר']


def test_an_id_with_a_quote_in_it(entities):
    rows, _ = run([dict(name='אחר', number="2' or '1'='1"), dict(name='טל', number="2'")],
                  add_fingerprint('res_1', 'name', source_id_field='number'))
    assert [row['entity_id'] for row in rows[0]] == [None, '1']


def test_a_name_with_a_colon(entities):
    rows, _ = run([dict(name='עמותה :אחרת')], add_fingerprint('res_1', 'name'))
    assert rows[0][0]['entity_id'] is None


def test_each_run_looks_in_the_table_again(entities, tmp_path):
    def names():
        return [row['entity_name'] for row in run([dict(name='טל', number='2'), dict(name='טל', number=None)],
                                                  add_fingerprint('res_1', 'name', source_id_field='number'))[0][0]]

    assert names() == ['עיריית רמת גן', 'טל בעמ']
    with create_engine('sqlite:///%s' % (tmp_path / 'entities.db')).begin() as conn:
        conn.execute(text("update entity_fingerprints set name = 'שם חדש'"))
    assert names() == ['שם חדש', 'שם חדש']


def test_a_name_that_is_the_id_of_another_entity(entities, tmp_path):
    with create_engine('sqlite:///%s' % (tmp_path / 'entities.db')).begin() as conn:
        conn.execute(text("insert into entity_fingerprints values ('3', '22', 'company', '22'), ('22', 'אחר', 'company', 'אחר')"))
    rows, _ = run([dict(name='טל', number='22'), dict(name='22', number=None)],
                  add_fingerprint('res_1', 'name', source_id_field='number'))
    assert [row['entity_id'] for row in rows[0]] == ['22', '3']
