import csv
import json
from decimal import Decimal

import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.budget.national.processed import (
    category_explanations, connected_items_explained, just_the_total, roof_names as roof_names_pipeline)
from datapackage_pipelines_budgetkey.pipelines.budget.national.processed.category_explanations import parse
from datapackage_pipelines_budgetkey.pipelines.budget.national.processed.connected_items_explained import (
    add_explanations)
from datapackage_pipelines_budgetkey.pipelines.budget.national.processed.just_the_total import only_the_total
from datapackage_pipelines_budgetkey.pipelines.budget.national.processed.roof_names import is_roof, roof_names

TEAM = 'צוות מפתח התקציב'


def item(code, year=2020, title='סעיף', net_revised=1):
    return dict(year=year, code=code, title=title, net_revised=net_revised)


def budget(*rows):
    return DF.Flow(
        list(rows),
        DF.update_resource(-1, name='budget', path='data/budget.csv'),
        *[DF.set_type(name, resources='budget', type=type)
          for name, type in dict(year='integer', code='string', title='string', net_revised='number').items()],
    )


def explanations(*rows):
    fields = ('budget_code', 'explanation', 'explanation_short', 'source')
    return DF.Flow(
        [dict(zip(fields, row)) for row in rows],
        DF.update_resource(-1, name='category-explanations'),
        *[DF.set_type(name, resources='category-explanations', type='string') for name in fields],
    )


# just-the-total

def test_only_the_item_00_of_each_year():
    rows, package, _ = DF.Flow(
        budget(item('00', 2019), item('0020'), item('000'), item('C0'), item(None), item('00', 2020)),
        only_the_total(),
    ).results()
    assert [(row['code'], row['year']) for row in rows[0]] == [('00', 2019), ('00', 2020)]
    assert [f.name for f in package.resources[0].schema.fields] == ['year', 'code', 'title', 'net_revised']
    assert [r.name for r in package.resources] == ['budget']


# roof-names

def test_roofs_are_codes_of_four_characters():
    # C101 is a functional category and not an office, but these were always included
    assert [code for code in ('00', '0020', '002043', 'C1', 'C101', 'C1011', '', None) if is_roof(item(code))] == \
        ['0020', 'C101']


def test_roof_names_keep_only_the_year_code_and_title():
    rows, package, _ = DF.Flow(
        budget(item('0020', title='חינוך'), item('002043'), item('0020', 2021, None), item('00')),
        roof_names(),
    ).results()
    assert rows[0] == [dict(year=2020, code='0020', title='חינוך'), dict(year=2021, code='0020', title=None)]
    resource, = package.descriptor['resources']
    assert (resource['name'], resource['path']) == ('concat', 'data/concat.csv')


# category-explanations

def test_a_row_for_each_category_in_a_heading():
    assert list(parse('''
text before the first heading is left out
### C11 C12   שם
first line

- an item
* another item
#### מקור אחר
last line
### heading without a category
left out too
### C2  שם
text
'''.splitlines(), 'explanation')) == [
        dict(budget_code=code, source='מקור אחר',
             explanation='<p>first line</p><li>an item</li><li>another item</li><p>last line</p>')
        for code in ('C11', 'C12')
    ] + [dict(budget_code='C2', source=TEAM, explanation='<p>text</p>')]


def test_a_heading_without_text():
    assert list(parse(['### C1 א', '### C2 ב', 'text'], 'explanation_short')) == [
        dict(budget_code='C1', source=TEAM, explanation_short=''),
        dict(budget_code='C2', source=TEAM, explanation_short='<p>text</p>'),
    ]


def test_the_files_of_explanations(tmp_path, monkeypatch):
    monkeypatch.setattr(category_explanations, 'OUTPUT', str(tmp_path))
    rows, *_ = category_explanations.flow().results()
    for field in ('explanation', 'explanation_short'):
        codes = [row['budget_code'] for row in rows[0] if row.get(field)]
        assert {'C1', 'C111'} <= set(codes)
        assert len(codes) == len(set(codes))
    package = json.loads((tmp_path / 'datapackage.json').read_text())
    resource, = package['resources']
    assert (package['name'], resource['name']) == ('category-explanations', 'category-explanations')
    assert resource['schema']['fields'] == [dict(name=name, type='string') for name in
                                            ('budget_code', 'explanation', 'explanation_short', 'source')]
    assert 'dpp:streaming' not in resource


# connected-items-explained

def test_both_explanations_are_added_to_the_item():
    rows, package, _ = DF.Flow(
        explanations(('C1', 'long', None, 'someone'), ('C2', None, 'only short', TEAM), ('C9', 'no item', None, TEAM),
                     ('C1', None, 'short', TEAM)),
        budget(item('0020'), item('C1', 2019), item('C1', 2020), item('C2')),
        add_explanations(),
    ).results()
    assert [r.name for r in package.resources] == ['budget']
    nothing = dict(explanation=None, explanation_short=None, explanation_source=None)
    both = dict(explanation='long', explanation_short='short', explanation_source=TEAM)
    assert rows[0] == [
        {**item('0020'), **nothing},      # Items without an explanation stay
        {**item('C1', 2019), **both},     # The source is of the last explanation
        {**item('C1', 2020), **both},
        {**item('C2'), **nothing, 'explanation_short': 'only short', 'explanation_source': TEAM},
    ]


def test_the_source_of_the_explanation_is_not_indexed():
    _, package, _ = DF.Flow(
        explanations(('C1', 'long', 'short', TEAM)),
        budget(item('C1')),
        add_explanations(),
    ).results()
    fields = {f['name']: f for f in package.descriptor['resources'][0]['schema']['fields']}
    assert list(fields) == ['year', 'code', 'title', 'net_revised',
                            'explanation', 'explanation_short', 'explanation_source']
    assert [name for name, field in fields.items() if 'es:index' in field] == ['explanation_source']
    assert fields['explanation_source']['es:index'] is False


# The whole flows, from the input's files to the output's files

NESTED = {
    'direction': dict(type='array', **{'es:keyword': True, 'es:itemType': 'string'}),
    'non_repeating': dict(type='array', **{'es:itemType': 'boolean'}),
    'hierarchy': dict(type='array', **{'es:index': False, 'es:itemType': 'string'}),
    'children': dict(type='array', **{'es:itemType': 'object', 'es:schema': {'fields': [
        {'name': 'code', 'type': 'string', 'es:keyword': True}, {'name': 'net_revised', 'type': 'number'}]}}),
    'history': dict(type='object', **{'es:index': False}),
}


def full_item(code, year, title='סעיף', **nested):
    """An item with lists and objects, as the real ones have"""
    return dict(item(code, year, title, Decimal('1234567.5')), **{**dict.fromkeys(NESTED), **nested})


FULL = dict(
    direction=['הוצאה', 'הכנסה'],
    non_repeating=[False, True],
    hierarchy=[['00', 'המדינה']],
    children=[dict(code='C111', title='בטחון', net_revised=145227308000),
              dict(code='C112', title='"פנים", ועוד', net_revised=0.5)],
    history={'2019': dict(net_revised=1170580.25, code_titles=['C1:בטחון'])},
)


def write_budget(folder, *rows):
    DF.Flow(
        list(rows),
        DF.update_resource(-1, name='budget', path='data/budget.csv'),
        *[DF.set_type(name, type=type)
          for name, type in dict(year='integer', code='string', title='string', net_revised='number').items()],
        *[DF.set_type(name, **options) for name, options in NESTED.items()],
        DF.set_primary_key(['code', 'year']),
        DF.update_package(name='the-input', title='The input'),
        DF.dump_to_path(str(folder)),
    ).process()
    return str(folder / 'datapackage.json')


def run_flow(module, folder):
    """Runs the flow, and returns what it wrote: the package, its only resource, and the rows as they're in the file"""
    _, package, _ = module.flow().results()
    # Without it dpp fails, and it shouldn't be in the file
    assert [r['dpp:streaming'] for r in package.descriptor['resources']] == [True]
    written = json.loads((folder / 'datapackage.json').read_text())
    resource, = written['resources']
    assert 'dpp:streaming' not in resource
    return written, resource, read_csv(folder / resource['path'])


def read_csv(path):
    with open(path, newline='') as f:
        return list(csv.DictReader(f))


def test_flow_of_just_the_total(tmp_path, monkeypatch):
    monkeypatch.setattr(just_the_total, 'INPUT', write_budget(
        tmp_path / 'in', full_item('00', 2019, **FULL), full_item('0020', 2019, **FULL), full_item('00', 2020)))
    monkeypatch.setattr(just_the_total, 'OUTPUT', str(tmp_path / 'out'))
    package, resource, rows = run_flow(just_the_total, tmp_path / 'out')

    assert (package['name'], package['title']) == ('national-budget-totals', 'National Budget Totals')
    assert (resource['name'], resource['path']) == ('budget', 'data/budget.csv')
    before = read_csv(tmp_path / 'in/data/budget.csv')
    assert rows == [before[0], before[2]]
    assert resource['schema'] == json.loads((tmp_path / 'in/datapackage.json').read_text())['resources'][0]['schema']


def test_flow_of_roof_names(tmp_path, monkeypatch):
    monkeypatch.setattr(roof_names_pipeline, 'INPUT', write_budget(
        tmp_path / 'in', full_item('00', 2019), full_item('0020', 2019, 'חינוך', **FULL),
        full_item('C111', 2020, 'בטחון'), full_item('002043', 2019)))
    monkeypatch.setattr(roof_names_pipeline, 'OUTPUT', str(tmp_path / 'out'))
    package, resource, rows = run_flow(roof_names_pipeline, tmp_path / 'out')

    assert (package['name'], package['title']) == ('national-budget-roof-names', 'National Budget Main Item Names')
    assert (resource['name'], resource['path']) == ('concat', 'data/concat.csv')
    assert {f['name']: f['type'] for f in resource['schema']['fields']} == \
        dict(year='integer', code='string', title='string')
    assert rows == [dict(year='2019', code='0020', title='חינוך'), dict(year='2020', code='C111', title='בטחון')]


def test_flows_of_the_explanations_and_of_the_items_with_them(tmp_path, monkeypatch):
    (tmp_path / 'category-explanations.md').write_text(
        '### C1 C9 בטחון\nטקסט "ארוך", ועוד\n- פריט\n', encoding='utf-8')
    (tmp_path / 'category-explanations-short.md').write_text('### C1 בטחון\n#### מקור\nקצר\n', encoding='utf-8')
    monkeypatch.setattr(category_explanations, 'FOLDER', str(tmp_path))
    monkeypatch.setattr(category_explanations, 'OUTPUT', str(tmp_path / 'explanations'))
    _, _, explanation_rows = run_flow(category_explanations, tmp_path / 'explanations')
    long = '<p>טקסט "ארוך", ועוד</p><li>פריט</li>'
    assert explanation_rows == [
        dict(budget_code='C1', explanation=long, explanation_short='', source=TEAM),
        dict(budget_code='C9', explanation=long, explanation_short='', source=TEAM),
        dict(budget_code='C1', explanation='', explanation_short='<p>קצר</p>', source='מקור'),
    ]

    monkeypatch.setattr(connected_items_explained, 'EXPLANATIONS', str(tmp_path / 'explanations/datapackage.json'))
    monkeypatch.setattr(connected_items_explained, 'BUDGET', write_budget(
        tmp_path / 'in', full_item('0020', 2020, **FULL), full_item('C1', 2019, **FULL), full_item('C1', 2020)))
    monkeypatch.setattr(connected_items_explained, 'OUTPUT', str(tmp_path / 'out'))
    package, resource, rows = run_flow(connected_items_explained, tmp_path / 'out')

    assert (package['name'], package['title'], package['revision']) == (
        'connected-items-explained', 'National Budget (Joined with category-explanations)', '2025.03.04')
    assert (resource['name'], resource['path']) == ('budget', 'data/budget.csv')
    # The search index needs the key and the attributes of all the fields
    before = json.loads((tmp_path / 'in/datapackage.json').read_text())['resources'][0]['schema']
    assert resource['schema']['primaryKey'] == ['code', 'year']
    assert resource['schema']['fields'] == before['fields'] + [
        dict(name='explanation', type='string', format='default'),
        dict(name='explanation_short', type='string', format='default'),
        {'name': 'explanation_source', 'type': 'string', 'format': 'default', 'es:index': False},
    ]
    # The items, with their lists and objects, are exactly as they were
    nothing = dict(explanation='', explanation_short='', explanation_source='')
    both = dict(explanation=long, explanation_short='<p>קצר</p>', explanation_source='מקור')
    assert rows == [{**row, **added} for row, added in
                    zip(read_csv(tmp_path / 'in/data/budget.csv'), (nothing, both, both))]
    assert {name: json.loads(rows[1][name]) for name in NESTED} == FULL
    assert rows[1]['net_revised'] == '1234567.5'
