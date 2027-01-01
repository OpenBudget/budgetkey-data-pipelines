import json

import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.budget.national.processed import category_explanations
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
