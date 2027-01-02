import json
from types import SimpleNamespace

import dataflows as DF
import pytest

from datapackage_pipelines_budgetkey.pipelines.budgetkey import functional_aggregates, indexable_documents
from tests.flow_output import run_flow, write_package

FIELDS = [
    {'name': 'code', 'type': 'string', 'es:keyword': True},
    {'name': 'year', 'type': 'integer'},
    {'name': 'title', 'type': 'string'},
    {'name': 'func_cls_title_1', 'type': 'array', 'es:itemType': 'string'},
    {'name': 'func_cls_title_2', 'type': 'array', 'es:itemType': 'string'},
    {'name': 'net_revised', 'type': 'number'},
]


def item(class1, class2, amount, code='0020010101', year=2026):
    return dict(code=code, year=year, title='סעיף', func_cls_title_1=[class1, 'אחר'], func_cls_title_2=[class2], net_revised=amount)


CLOCK = SimpleNamespace(datetime=SimpleNamespace(now=lambda: SimpleNamespace(year=2026)))


@pytest.fixture
def aggregates(monkeypatch, tmp_path):
    def run(*items):
        with monkeypatch.context() as patch:
            patch.setattr(functional_aggregates, 'INPUT', write_package(tmp_path / 'budget', 'budget', FIELDS, items))
            patch.setattr(functional_aggregates, 'OUTPUT', str(tmp_path / 'aggregates'))
            patch.setattr(functional_aggregates, 'datetime', CLOCK)
            return run_flow(functional_aggregates.flow(), tmp_path / 'aggregates', patch)
    return run


def test_budget_items():
    items = [
        item('א', 'ב', 10),
        item('א', 'ב', None),
        item('א', 'ב', 1.9),
        item('א', 'ב', -2.9),
        item('א', 'ב', 99, year=2025),
        item('א', 'ב', 99, code='00200101'),
        item('א', 'ב', 99, code='002001010199'),
    ]
    rows, dp, _ = DF.Flow(items, functional_aggregates.budget_items(2026)).results()
    assert rows == [[dict(func_cls_title_1='א', func_cls_title_2='ב', net_revised=amount, year=2026) for amount in (10, 0, 1, -2)]]


def test_aggregates_flow(aggregates):
    output = aggregates(item('ב', 'ג', 5), item('א', 'ד', 1), item('א', 'ג', 2), item('ב', 'ג', 7), item('ב', 'ג', 9, year=2025))
    assert (output.package['name'], output.package['title']) == (
        'budget-functional-aggregates', 'Main Page - Aggregated budget by functional classifications')
    assert (output.resource['name'], output.resource['path']) == ('budget-functional-aggregates', 'data/budget-functional-aggregates.csv')
    assert 'dpp:streaming' not in output.resource
    assert output.resource['schema']['fields'] == [
        {'name': name, 'type': type}
        for name, type in (('func_cls_title_1', 'string'), ('func_cls_title_2', 'string'), ('net_revised', 'integer'))]
    assert output.text.splitlines() == ['func_cls_title_1,func_cls_title_2,net_revised', 'א,ג,2', 'א,ד,1', 'ב,ג,12']
    assert output.written == ['file']


def test_nothing_for_this_year_yet(aggregates):
    assert aggregates(item('א', 'ב', 1, year=2025)).text.splitlines() == ['func_cls_title_1,func_cls_title_2,net_revised']


def run_documents(monkeypatch, tmp_path):
    monkeypatch.setattr(indexable_documents, 'INPUT', str(tmp_path / 'aggregates/datapackage.json'))
    monkeypatch.setattr(indexable_documents, 'OUTPUT', str(tmp_path / 'documents'))
    return run_flow(indexable_documents.flow(), tmp_path / 'documents', monkeypatch)


def test_documents_flow(aggregates, monkeypatch, tmp_path):
    aggregates(item('ב', 'ג', 5), item('א', 'ד', 1))
    output = run_documents(monkeypatch, tmp_path)
    assert {k: output.package[k] for k in ('name', 'title', 'description')} == dict(
        name='indexable-documents', title='Indexable Documents',
        description='Indexable documents with key and value (to be used in the website)')
    assert (output.resource['name'], output.resource['path']) == ('document', 'data/documents.csv')
    assert 'dpp:streaming' not in output.resource
    assert output.resource['schema'] == dict(
        fields=[{'name': 'key', 'type': 'string'}, {'name': 'value', 'type': 'array', 'es:itemType': 'object', 'es:index': False}],
        primaryKey=['key'])
    row, = output.rows
    assert row['key'] == 'budget-functional-aggregates'
    assert json.loads(row['value']) == [
        dict(func_cls_title_1='א', func_cls_title_2='ד', net_revised=1),
        dict(func_cls_title_1='ב', func_cls_title_2='ג', net_revised=5)]
    assert 'א' in row['value']
    assert output.written == ['file']


def test_a_document_without_rows(aggregates, monkeypatch, tmp_path):
    aggregates(item('א', 'ב', 1, year=2025))
    assert run_documents(monkeypatch, tmp_path).text.splitlines() == ['key,value', 'budget-functional-aggregates,[]']


def test_every_resource_is_a_document():
    rows, _, _ = DF.Flow([dict(a=1), dict(a=2)], [dict(b=3)], indexable_documents.collate).results()
    assert rows == [[dict(key='res_1', value=[dict(a=1), dict(a=2)]), dict(key='res_2', value=[dict(b=3)])]]
