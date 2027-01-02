import csv

import pytest

from datapackage_pipelines_budgetkey.pipelines.entities.associations.registrar import association_registry
from datapackage_pipelines_budgetkey.processors import data_gov_il_resource
from tests.flow_output import run_flow, table


@pytest.fixture
def run(monkeypatch, tmp_path):
    def run(*rows):
        path = str(tmp_path / 'download.csv')
        with open(path, 'w', newline='', encoding='utf-8-sig') as f:
            writer = csv.writer(f)
            writer.writerows([('מספר עמותה', 'תאריך רישום עמותה', 'שם עמותה בעברית', 'סטטוס עמותה')] + list(rows))
        asked = []
        with monkeypatch.context() as patch:
            patch.setattr(data_gov_il_resource, 'get_resource_by_id', lambda *args: asked.append(args) or ('https://source', path))
            patch.setattr(association_registry, 'OUTPUT', str(tmp_path / 'out'))
            patch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s' % (tmp_path / 'db.sqlite'))
            output = run_flow(association_registry.flow(), tmp_path / 'out', patch)
        assert asked == [('moj-amutot', 'be5b7935-3922-45d4-9638-08871b17ec95')]
        return output
    return run


def test_flow(run, tmp_path):
    output = run(('580000001', '31/01/2020', ' עמותה א ', 'רשומה'), ('580000002', '01/12/1999', 'עמותה "ב"', 'רשומה'))
    assert (output.package['name'], output.package['title']) == ('association-registry', 'עמותות פעילות מרשם העמותות')
    assert output.package['sources'] == [dict(title='moj-amutot/None', path='https://source')]
    assert (output.resource['name'], output.resource['path']) == ('association-registry', 'data/association-registry.csv')
    assert 'dpp:streaming' not in output.resource and 'primaryKey' not in output.resource['schema']
    assert [(f['name'], f['type'], f['format']) for f in output.resource['schema']['fields']] == [
        ('Association_Number', 'string', 'default'),
        ('Association_Registration_Date', 'date', '%Y-%m-%d'),
        ('Association_Name', 'string', 'default'),
    ]
    assert output.text.splitlines() == [
        'Association_Number,Association_Registration_Date,Association_Name',
        '580000001,2020-01-31,עמותה א',
        '580000002,1999-12-01,"עמותה ""ב"""',
    ]
    assert table(tmp_path / 'db.sqlite', 'association_registry') == ([dict(row) for row in output.rows], [])
    assert output.written == ['file', 'table']


def test_missing_values(run, tmp_path):
    output = run(('580000001', '', 'עמותה א', ''), ('', '31/01/2020', '', ''))
    assert output.text.splitlines()[1:] == ['580000001,,עמותה א', ',2020-01-31,']


def test_a_bad_file_keeps_the_previous_table(run, tmp_path):
    run(('580000001', '31/01/2020', 'עמותה א', 'רשומה'))
    with pytest.raises(Exception):
        run(('580000002', '31/01/2020', 'עמותה ב', 'רשומה'), ('580000003', '2020-01-31', 'עמותה ג', 'רשומה'))
    rows, _ = table(tmp_path / 'db.sqlite', 'association_registry')
    assert [row['Association_Number'] for row in rows] == ['580000001']
