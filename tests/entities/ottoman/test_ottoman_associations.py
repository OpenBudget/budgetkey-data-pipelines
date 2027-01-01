import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.entities.ottoman import ottoman_associations
from datapackage_pipelines_budgetkey.pipelines.entities.ottoman.ottoman_associations import associations, process_row


def test_process_row_short_id_return_none():
    row = {'id': '21'}
    result = process_row(row)
    assert result is None


def test_process_row_fix_id_strip_name_address():
    row = {'id': '123456789.0', 'name': '  my name  ', 'address': '  my address  '}
    result = process_row(row)
    assert result['id'] == '123456789'
    assert result['name'] == 'my name'
    assert result['address'] == 'my address'


def source_row(id, name='Association', address='Street 1'):
    # The first step loads everything as text, and an empty cell as 'None'
    return {'מספר ישות': id, 'שם הישות (שם האגודה)': name, 'כתובת': address, 'another column': 'x'}


def test_associations():
    rows, dp, _ = DF.Flow(
        [source_row('589000001'), source_row('589000002.0', ' Name. ', ' '), source_row('Total'), source_row('589000003', address='')],
        associations(),
    ).results()
    kind = 'ottoman-association'
    assert rows == [[
        dict(id='589000001', name='Association', address='Street 1', kind=kind),
        dict(id='589000002', name='Name', address=None, kind=kind),
        dict(id='589000003', name='Association', address=None, kind=kind),
    ]]
    assert [(f['name'], f['type']) for f in dp.descriptor['resources'][0]['schema']['fields']] ==         [('id', 'string'), ('name', 'string'), ('address', 'string'), ('kind', 'any')]


def test_flow(run_flow):
    package, data, columns, table = run_flow(ottoman_associations, 'ottoman_associations', [source_row('589000001', address='')])
    assert package['name'] == 'ottoman-association-registry'
    assert package['revision'] == '2026-07-05T00:00:00'
    assert [r['name'] for r in package['resources']] == ['ottoman-association-registry']
    assert data == ['id,name,address,kind', '589000001,Association,,ottoman-association']
    assert columns == [(f, 'TEXT', False) for f in ('id', 'name', 'address', 'kind')]
    assert table == [('589000001', 'Association', None, 'ottoman-association')]
