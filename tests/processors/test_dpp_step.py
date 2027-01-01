"""The four processors as dpp runs them: a process that reads the package and the rows, and writes them"""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

ROOT = Path(__file__).parents[2]


def run(processor, parameters, resources):
    """resources: {name: (fields, rows)}. Returns the package and the rows of each resource"""
    package = dict(name='test', resources=[
        {'name': name, 'path': 'data/%s.csv' % name, 'dpp:streaming': True, 'schema': dict(fields=fields)}
        for name, (fields, _) in resources.items()])
    lines = ['{}', json.dumps(package)]
    for _, rows in resources.values():
        lines += [''] + [json.dumps(row) for row in rows]
    lines += ['', '{"stat": 1}', '']
    ret = subprocess.run(
        [sys.executable, str(ROOT / 'datapackage_pipelines_budgetkey/processors' / (processor + '.py')),
         '1', json.dumps(parameters), 'False', ''],
        input='\n'.join(lines), capture_output=True, text=True, env=dict(os.environ, PYTHONPATH=str(ROOT)))
    if ret.returncode:
        raise RuntimeError(ret.stderr)
    _, package, _, *rest = ret.stdout.rstrip('\n').split('\n')
    *blocks, stats = '\n'.join(rest).split('\n\n')
    assert json.loads(stats) == dict(stat=1)
    return json.loads(package), [[json.loads(line) for line in block.split('\n')] for block in blocks]


# As dpp passes amounts and dates, also inside lists. (In published files they're plain numbers and texts)
AMOUNT, DAY = {'type{decimal}': '1.50'}, {'type{date}': '2026-01-02'}
PAYMENTS = [dict(executed=AMOUNT, day=DAY)]
OTHER = ([dict(name='text', type='string'), dict(name='payments', type='array')],
         [dict(text=' with spaces ', payments=PAYMENTS)])


@pytest.mark.parametrize('processor,parameters,fields,rows,added,expected', [
    ('fingerprint', {'resource-name': 'main', 'source-field': 'name', 'target-field': 'fp', 'unique-fingerprints': True},
     [dict(name='name', type='string')], [dict(name=' abc 12 ', payments=PAYMENTS), dict(name='12 abc')],
     [{'name': 'fp', 'type': 'string', 'es:index': False}],
     [dict(name=' abc 12 ', payments=PAYMENTS, fp='12 abc'), dict(name='12 abc', fp=None)]),
    ('collate', {'resource': 'main', 'key': ['id'], 'collated-field-name': 'rest'},
     [dict(name='id', type='string'), dict(name='a', type='string')],
     [dict(id=' 1 ', a=' x ', amount=AMOUNT, day=DAY, payments=PAYMENTS)],
     [{'name': 'rest', 'type': 'object', 'es:schema': {'fields': [dict(name='a', type='string')]}}],
     # Only the amounts and dates inside lists stay as they are
     [dict(id=' 1 ', rest=dict(a=' x ', amount=1.5, day='2026-01-02', payments=PAYMENTS))]),
    ('unwind_array', {'resource': 'main', 'array-field': 'items', 'unwound-field': 'item'},
     [dict(name='id', type='string'), dict(name='items', type='array')], [dict(id=' 1 ', items=PAYMENTS + [' x '])],
     [dict(name='item', type='string')], [dict(id=' 1 ', item=PAYMENTS[0]), dict(id=' 1 ', item=' x ')]),
])
def test_the_data_passes_as_it_is(processor, parameters, fields, rows, added, expected):
    """Also the other resources, the texts with spaces around them, and a descriptor without default attributes"""
    package, results = run(processor, parameters, dict(other=OTHER, main=(fields, rows)))
    assert results == [OTHER[1], expected]
    assert package['resources'][0]['schema'] == dict(fields=OTHER[0])
    assert package['resources'][1]['schema'] == dict(fields=fields[:1] + added)


def test_fingerprint_finds_an_entity_by_its_id(tmp_path, monkeypatch):
    db = 'sqlite:///%s' % (tmp_path / 'entities.db')
    with create_engine(db).begin() as conn:
        conn.execute(text('create table entity_fingerprints (id text, name text, kind text, fingerprint text)'))
        conn.execute(text("insert into entity_fingerprints values ('1', 'abc', 'company', 'abc')"))
    monkeypatch.setenv('DPP_DB_ENGINE', db)
    parameters = {'resource-name': 'main', 'source-field': 'name', 'source-id-field': 'number'}
    fields = [dict(name='name', type='string'), dict(name='number', type='string')]
    package, rows = run('fingerprint', parameters, dict(main=(fields, [dict(name='other', number='1')])))
    assert rows == [[dict(name='other', number='1', entity_id='1', entity_name='abc', entity_kind='company')]]
    assert [f['name'] for f in package['resources'][0]['schema']['fields']] == [
        'name', 'number', 'entity_id', 'entity_name', 'entity_kind']


@pytest.mark.parametrize('as_bool,value,type', [(True, True, 'boolean'), (None, AMOUNT, 'number')])
def test_limit_last_years(as_bool, value, type):
    parameters = dict(year_column='year', target_column='last', amount_column='amount', as_bool=as_bool)
    fields = [dict(name='year', type='integer'), dict(name='amount', type='number')]
    package, rows = run('limit_last_years', parameters, dict(main=(fields, [dict(year=2100, amount=AMOUNT, payments=PAYMENTS)])))
    assert rows == [[dict(year=2100, amount=AMOUNT, payments=PAYMENTS, last=value)]]
    assert package['resources'][0]['schema']['fields'] == fields + [dict(name='last', type=type)]


def test_a_failure_stops_the_pipeline():
    with pytest.raises(RuntimeError, match="KeyError: 'year'"):
        run('limit_last_years', dict(year_column='year', target_column='last', as_bool=True), dict(other=OTHER))
