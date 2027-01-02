"""The main pipelines of the national budget, from the yearly files to the items with their history. All rows are made up"""
import csv
import datetime
import json
import sqlite3
from decimal import Decimal

import dataflows as DF
import openpyxl
import pytest

from datapackage_pipelines_budgetkey.pipelines.budget.national.original import national_budgets
from datapackage_pipelines_budgetkey.pipelines.budget.national.processed import (
    aggregated_yearly, connected_national_budgets, with_extras)
from datapackage_pipelines_budgetkey.pipelines.budget.national.processed.aggregated_yearly import (
    children_of, levels_of, set_level_columns, sum_items)
from datapackage_pipelines_budgetkey.pipelines.budget.national.processed.connected_national_budgets import (
    connect_items, find_previous, history_of, load_curated, score)

ORIGINAL, APPROVED, EXECUTED = 'מקורי', 'מאושר', 'ביצוע'


def read(folder):
    """The package, and the rows of each resource as they are in the files"""
    package = json.loads((folder / 'datapackage.json').read_text())
    rows = {}
    for resource in package['resources']:
        with open(folder / resource['path'], newline='') as f:
            rows[resource['name']] = list(csv.DictReader(f))
    return package, rows


def table(path, name):
    with sqlite3.connect(path) as conn:
        conn.row_factory = sqlite3.Row
        rows = [dict(row) for row in conn.execute('SELECT * FROM %s' % name)]
        key = [column[1] for column in sorted(conn.execute('PRAGMA table_info(%s)' % name), key=lambda c: c[5]) if column[5]]
        tables = [t for t, in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
    return rows, key, tables


# national-budgets

def write_year(path, *rows):
    book = openpyxl.Workbook()
    sheet = book.active
    header = list(rows[0])
    sheet.append(header)
    for row in rows:
        sheet.append([row.get(name) for name in header])
    book.save(path)


def test_a_file_for_each_year():
    assert list(national_budgets.FILES) == list(range(1997, 2027))
    assert all(str(year) in name for year, name in national_budgets.FILES.items())
    assert len(set(national_budgets.FILES.values())) == 30


def test_flow_of_national_budgets(tmp_path, monkeypatch):
    def source(year, title, phase, **more):
        return {'שנה': year, 'שם סעיף': title, 'סוג תקציב': phase, 'קוד סעיף': '05', 'הוצאה נטו': 12.5,
                'קוד מיון רמה 1': '1', **more}

    write_year(tmp_path / '2019.xlsx',
               source(2019, 'ראשון', ORIGINAL, **{'עמודה אחרת': 'x'}),
               source(2019, 'בלי סוג תקציב', None),
               source(None, 'בלי שנה', ORIGINAL),
               source(2019, 'שורת סיכום', ORIGINAL, **{'קוד מיון רמה 1': 'ZZZ'}))
    write_year(tmp_path / '2020.xlsx', source(2020, 'שני', EXECUTED, כמות=3, עבצ=None, **{'תקציב קורונה': 7}))
    monkeypatch.setattr(national_budgets, 'SOURCE', str(tmp_path) + '/')
    monkeypatch.setattr(national_budgets, 'FILES', {2019: '2019.xlsx', 2020: '2020.xlsx'})
    monkeypatch.setattr(national_budgets, 'OUTPUT', str(tmp_path / 'out'))
    dp, _ = national_budgets.flow().process()
    assert [r.descriptor['dpp:streaming'] for r in dp.resources] == [True]

    package, rows = read(tmp_path / 'out')
    assert (package['name'], package['title'], package['revision']) == \
        ('national-budget', 'National Budget', '2026-06-30')
    resource, = package['resources']
    assert (resource['name'], resource['path']) == ('national-budget', 'data/national-budget.csv')
    types = {f['name']: f['type'] for f in resource['schema']['fields']}
    assert set(types) == set(national_budgets.FIELDS) and len(types) == 39
    assert sorted(name for name, type in types.items() if type != 'string') == ['כמות', 'עבצ']
    assert 'dpp:streaming' not in resource

    first, second = rows['national-budget']
    assert (first['שנה'], first['שם סעיף'], first['קוד סעיף'], first['הוצאה נטו']) == ('2019', 'ראשון', '05', '12.5')
    assert (first['כמות'], first['תקציב קורונה']) == ('', '')       # Not in the file of this year
    assert (second['שם סעיף'], second['כמות'], second['עבצ'], second['תקציב קורונה']) == ('שני', '3', '', '7')


# aggregated-yearly

def budget_row(code='20430101', year=2020, phase=APPROVED, **more):
    """A row after the concatenation of aggregated-yearly, with an item of 8 digits"""
    row = dict.fromkeys(aggregated_yearly.FIELDS)
    row.update(
        year=year, phase=phase, direction='הוצאה', non_repeating=False,
        func_cls_code_1='2', func_cls_title_1='חברה', func_cls_code_2='1', func_cls_title_2='חינוך',
        econ_cls_code_1='1', econ_cls_title_1='שכר', econ_cls_code_2='30', econ_cls_title_2='שכר עבודה',
        admin_cls_code_0='1', admin_cls_title_0='הוצאה', net=Decimal('1.5'), personnel=Decimal('2'),
    )
    for digits, title in ((2, 'משרד'), (4, 'תחום'), (6, 'תכנית'), (8, 'תקנה')):
        row['admin_cls_code_%d' % digits] = code[:digits - 8] if digits < 8 else code
        row['admin_cls_title_%d' % digits] = title
    row.update(more)
    return row


def sums(*rows, fixes=None):
    return {(row['year'], row['code']): row for row in sum_items(iter(rows), {} if fixes is None else fixes)}


def test_the_levels_above_an_item():
    levels = {item['code']: item for item in levels_of(budget_row())}
    assert [(code, item['title'], item['depth'], item['parent']) for code, item in levels.items()] == [
        ('0020', 'משרד', 1, '00'),
        ('002043', 'תחום', 2, '0020'),
        ('00204301', 'תכנית', 3, '002043'),
        ('0020430101', 'תקנה', 4, '00204301'),
        ('00', 'המדינה', 0, None),
        ('C2', 'חברה', -2, None),
        ('C201', 'חברה / חינוך', -1, 'C2'),
    ]
    assert levels['0020430101']['hierarchy'] == \
        [['00', 'המדינה'], ['0020', 'משרד'], ['002043', 'תחום'], ['00204301', 'תכנית']]
    assert levels['0020']['hierarchy'] == [['00', 'המדינה']]
    assert levels['00']['hierarchy'] == []
    assert levels['C2']['hierarchy'] == [['00', 'המדינה']]
    assert levels['C201']['hierarchy'] == [['00', 'המדינה'], ['C2', 'חברה']]


def test_codes_without_leading_zeros_and_missing_titles():
    row = budget_row(admin_cls_code_2='5', admin_cls_code_4='510', admin_cls_code_6='51011', admin_cls_code_8='5101102',
                     admin_cls_title_6=None)
    levels = {item['code']: item['title'] for item in levels_of(row)}
    assert list(levels)[:4] == ['0005', '000510', '00051011', '0005101102']
    assert levels['00051011'] == 'לא ידוע'


def test_an_item_that_ends_at_a_higher_level():
    row = budget_row(admin_cls_code_6=None, admin_cls_code_8=None)
    assert [item['code'] for item in levels_of(row)] == ['0020', '002043', '00', 'C2', 'C201']


@pytest.mark.parametrize('code,economic,expected', [
    ('83010101', '30', ['00', 'C2', 'C201']),
    ('84010101', '30', []),                         # Repayment of debts
    ('84010101', '266', ['00', 'C2', 'C201']),
    ('00010101', '30', ['C2', 'C201']),             # Income
])
def test_what_is_in_the_total_of_the_state(code, economic, expected):
    levels = [item['code'] for item in levels_of(budget_row(code, econ_cls_code_2=economic))]
    assert levels[4:] == expected


def test_income_is_not_below_the_state():
    levels = {item['code']: item for item in levels_of(budget_row('00010101'))}
    assert levels['0000']['parent'] is None and levels['0000']['hierarchy'] == []
    assert levels['000001']['hierarchy'] == [['0000', 'משרד']]


def test_one_row_with_the_amounts_of_all_the_phases():
    rows = sums(
        budget_row(phase=ORIGINAL, net=Decimal('1.5')),
        budget_row(phase=APPROVED, net=Decimal('2'), direction='הכנסה'),
        budget_row(phase=EXECUTED, net=None),
        budget_row('20430102', phase=APPROVED, net=Decimal('3'), econ_cls_title_1='העברות  פנים תקציביות'),
    )
    item = rows[2020, '0020430101']
    assert (item['net_allocated'], item['net_revised'], item['net_executed']) == (1500, 2000, 0)
    assert item['personnel_revised'] == 2               # Not in thousands
    assert item['direction'] == ['הוצאה', 'הכנסה']
    assert (item['total_direction_income'], item['total_direction_expense']) == (2000, 0)
    # A field that none of the rows has is missing, and isn't 0
    assert item['total_econ_cls_salaries'] == 2000 and item['total_econ_cls_internal_transfers'] is None
    assert rows[2020, '0020430102']['net_allocated'] is None

    program = rows[2020, '00204301']
    assert (program['net_allocated'], program['net_revised']) == (1500, 5000)
    assert program['total_econ_cls_internal_transfers'] == 3000
    assert program['econ_cls_title_1'] == ['שכר', 'העברות  פנים תקציביות']
    assert json.loads(program['func_cls_json'][0]) == ['2', 'חברה', '1', 'חינוך']
    assert len(program['econ_cls_json']) == 2
    assert (program['budget_kind_code'], program['admin_cls_code_0'], program['non_repeating']) == ('1', ['1'], [False])
    assert program['is_proposal'] is False
    assert set(program) == {f['name'] for f in aggregated_yearly.RESOURCE['schema']['fields']}


def test_lists_are_without_missing_values():
    rows = sums(budget_row(econ_cls_title_2=None, admin_cls_title_0=None), budget_row('20430102'))
    assert rows[2020, '0020430101']['econ_cls_title_2'] == []
    assert rows[2020, '00204301']['econ_cls_title_2'] == ['שכר עבודה']
    # Other fields have the last value that isn't missing
    assert rows[2020, '0020430101']['budget_kind_title'] is None
    assert rows[2020, '00204301']['budget_kind_title'] == 'הוצאה'
    rows = sums(budget_row(admin_cls_title_6='שם ישן'), budget_row('20430102', admin_cls_title_6='שם חדש'))
    assert rows[2020, '00204301']['title'] == 'שם חדש'


def test_the_first_values_of_all_the_lists_are_of_the_same_row():
    # Readers take the first value of each list, and show them together
    first = dict(func_cls_title_1='ת', func_cls_title_2='א', econ_cls_title_1='קניות', econ_cls_title_2='א')
    second = dict(func_cls_title_1='א', func_cls_title_2='ת', econ_cls_title_1='העברות', econ_cls_title_2='ת')
    for rows in ((first, second, first), (second, first, second)):
        row = sums(*[budget_row(**more) for more in rows])[2020, '0020430101']
        assert {name: row[name] for name in first} == {name: [r[name] for r in rows[:2]] for name in first}
        assert [json.loads(row[name][0])[1::2] for name in ('func_cls_json', 'econ_cls_json')] == \
            [list(rows[0].values())[:2], list(rows[0].values())[2:]]


def test_an_unknown_economic_class_fails():
    with pytest.raises(KeyError):
        sums(budget_row(econ_cls_title_1='סיווג חדש'))
    # This class is known, and has no field
    item = sums(budget_row(econ_cls_title_1='*** ביצוע ללא מקביל בתקציב ***'))[2020, '00']
    assert [name for name, value in item.items() if name.startswith('total_') and value is not None] == \
        ['total_direction_expense']


def test_rows_are_ordered_by_year_and_code():
    rows = list(sum_items(iter([budget_row(year=2019), budget_row('20430102'), budget_row('05010101')]), {}))
    assert [(row['year'], row['code']) for row in rows] == sorted((row['year'], row['code']) for row in rows)
    assert len(rows) == 7 + 4 + 4 + 3


def test_the_rows_of_a_year_must_be_together():
    with pytest.raises(AssertionError, match='2019'):
        list(sum_items(iter([budget_row(year=2019), budget_row(year=2020), budget_row(year=2019)]), {}))


def test_the_current_year_starts_from_the_original_budget():
    year = aggregated_yearly.LAST_COMPLETED_YEAR
    rows = sums(budget_row(year=year, phase=ORIGINAL), budget_row(year=year + 1, phase=ORIGINAL))
    assert (rows[year, '00']['net_allocated'], rows[year, '00']['net_revised']) == (1500, None)
    assert (rows[year + 1, '00']['net_allocated'], rows[year + 1, '00']['net_revised']) == (1500, 1500)


def test_a_fix_changes_the_revised_budget_of_the_program_and_above():
    fix = dict(year=2020, code='00204301', net=Decimal('100'), gross=Decimal('7'), personnel=None)
    fixes = {(2020, '00204301'): fix, (2020, '00209999'): fix}
    rows = sums(
        budget_row(phase=ORIGINAL),
        budget_row(phase=APPROVED),
        budget_row('20430102', phase=APPROVED),
        budget_row('20430201', phase=APPROVED),
        fixes=fixes,
    )
    assert rows[2020, '0020430101']['net_revised'] == 1500      # The fix doesn't say which item it belongs to
    assert rows[2020, '00204301']['net_revised'] == 3100        # Once, though the program has two items
    assert rows[2020, '00204301']['net_allocated'] == 1500
    assert rows[2020, '00204302']['net_revised'] == 1500
    assert [rows[2020, code]['net_revised'] for code in ('002043', '0020', '00', 'C2', 'C201')] == [4600] * 5
    assert rows[2020, '00204301']['total_direction_expense'] == 3100
    assert rows[2020, '00204301']['gross_revised'] == 0         # An amount of 0 isn't fixed
    assert rows[2020, '00204301']['personnel_revised'] == 4
    assert list(fixes) == [(2020, '00209999')]


def test_children_are_whole_numbers_and_may_miss_amounts():
    row = {'children-code': ['0020', '0021'], 'children-title': ['א', 'ב'],
           'children-net_allocated': [], 'children-net_revised': [Decimal('10.9'), Decimal('-3.9')]}
    assert children_of(row) == [
        dict(code='0020', net_allocated=None, net_revised=10, title='א'),
        dict(code='0021', net_allocated=None, net_revised=-3, title='ב'),
    ]


def test_columns_of_each_level():
    row = dict(code='00204301', title='תכנית', hierarchy=[['00', 'המדינה'], ['0020', 'משרד'], ['002043', 'תחום']])
    set_level_columns(row)
    assert {k: v for k, v in row.items() if 'level' in k} == dict(
        code_level2='20', title_level2='משרד', code_level4='2043', title_level4='תחום',
        code_level6='204301', title_level6='תכנית')
    for hierarchy in ([], None):
        row = dict(code='00', title='המדינה', hierarchy=hierarchy)
        set_level_columns(row)
        assert list(row) == ['code', 'title', 'hierarchy']


# connected-national-budgets

def item(code, title='חינוך', year=2020, net=5.0, children=None, **more):
    return dict(dict(year=year, code=code, title=title, net_revised=net, net_allocated=None, children=children), **more)


def texts(*items):
    return {i['code']: json.dumps(dict(i, history={})) for i in items}


def codes(row, last_year, curated=None):
    return [i['code'] for i in find_previous(row, last_year, curated or {})]


def child(code, title='חינוך'):
    return dict(code=code, title=title, net_revised=1)


def test_the_same_code_with_a_similar_title():
    last_year = texts(item('0020', 'משרד החינוך', 2019), item('0021', 'בריאות', 2019))
    assert codes(item('0020', 'משרד החינוך והתרבות'), last_year) == ['0020']
    assert codes(item('0021', 'תחבורה'), last_year) == []
    assert codes(item('0022'), last_year) == []


def test_an_item_that_was_never_used_has_no_history():
    last_year = texts(item('0020', year=2019), item('C2', year=2019), item('0020430199', year=2019))
    assert codes(item('0020', net=0.0), last_year) == []
    assert codes(item('0020', net=None), last_year) == []
    assert codes(item('0020', net=-1.0), last_year) == ['0020']
    assert codes(item('0020', net=0.0, net_executed=1.0), last_year) == ['0020']
    # Except for categories, and for reserves (99)
    assert codes(item('C2', net=0.0), last_year) == ['C2']
    assert codes(item('0020430199', net=0.0), last_year) == ['0020430199']


def test_a_new_item_with_children_that_are_not_new():
    last_year = texts(item('002001', year=2019), item('002102', year=2019))
    new = item('0030', children=[child('002001'), child('002102')])
    assert codes(new, last_year) == ['002001', '002102']
    for children in ([child('002001'), child('003003')], [child('003003'), child('002001')]):   # One of them is new
        assert codes(item('0030', children=children), last_year) == []
    assert codes(item('0030', children=[]), last_year) == []


def test_connections_that_we_wrote_come_first():
    last_year = texts(item('0020', year=2019), item('0021', 'אחר', 2019), item('0022', 'אחר', 2019))
    assert codes(item('0020'), last_year, {(2020, '0020'): [[2019, '0021'], [2019, '0022']]}) == ['0021', '0022']
    assert codes(item('0020'), last_year, {(2020, '0020'): []}) == []               # It's new
    assert codes(item('0020'), last_year, {(2019, '0020'): []}) == ['0020']         # Of another year
    # When the written code doesn't exist, we look for the item itself
    assert codes(item('0020'), last_year, {(2020, '0020'): [[2019, '9999']]}) == ['0020']
    # Also for the children
    new = item('0030', children=[child('003001')])
    assert codes(new, last_year, {(2020, '003001'): [[2019, '0021']]}) == ['0021']
    with pytest.raises(AssertionError):
        codes(item('0020'), last_year, {(2020, '0020'): [[2018, '0020']]})


def test_history_sums_the_amounts_of_all_the_previous_items():
    history = history_of([
        item('0020', 'א', 2019, 5.0, depth=1, is_proposal=False, parent='00',
             history={'2018': dict(net_revised=1.0, code_titles=['0019:ישן'])}),
        item('0021', 'ב', 2019, 7.0, depth=1, history={'2018': dict(net_revised=2.0, code_titles=['0019:ישן'])}),
    ])
    assert history == {
        '2018': dict(net_revised=3.0, code_titles=['0019:ישן']),
        '2019': dict(net_revised=12.0, depth=2, is_proposal=0, code_titles=['0020:א', '0021:ב']),
    }


def test_each_item_is_in_the_output_once_in_its_last_year():
    rows = list(connect_items(iter([
        item('0020', 'א', 2018, Decimal('1.5')), item('0021', 'ישן', 2018),
        item('0022', 'ב', 2019, Decimal('2'), children=[child('0020', 'א')]), item('0023', 'חדש', 2019),
        item('0022', 'ב', 2020, Decimal('3')),
    ]), {}))
    assert [(row['year'], row['code'], list(row['history'])) for row in rows] == [
        (2018, '0021', []), (2019, '0023', []), (2020, '0022', ['2018', '2019'])]
    assert rows[-1]['net_revised'] == 3.0
    assert rows[-1]['history'] == {
        '2018': dict(net_revised=1.5, code_titles=['0020:א']),
        '2019': dict(net_revised=2.0, code_titles=['0022:ב']),
    }


def test_two_items_may_continue_the_same_one():
    rows = list(connect_items(iter([
        item('0020', year=2019), item('0030', children=[child('0020')]), item('0031', children=[child('0020')]),
    ]), {}))
    assert [(row['code'], list(row['history'])) for row in rows] == [('0030', ['2019']), ('0031', ['2019'])]


def test_score_goes_down_with_the_years():
    assert score(item('0020', net=8000.0, year=2020), 2020) == 8
    assert score(item('0020', net=8000.0, year=2020), 2021) == 8
    assert score(item('0020', net=8000.0, year=2020), 2024) == 4
    assert score(item('0020', net=8000.0, year=2027), 2026) == 8
    assert score(item('0000', net=8000.0), 2020) == score(item('C8', net=8000.0), 2020) == 4     # Income
    for net in (None, 0.0, -9000.0, 1.0):
        assert score(item('0020', net=net), 2020) == 1
    assert score(item('0020', net=8000.0, year=datetime.date.today().year)) == 8


def write_curated(folder, rows, sheet_rows):
    (folder / 'budget_conversions.json').write_text(json.dumps(rows))
    book = openpyxl.Workbook()
    sheet = book.create_sheet('Curated')
    for row in [('current', 'previous'), *sheet_rows]:
        sheet.append(row)
    book.save(folder / 'budget_conversions.xlsx')


def test_the_sheet_overrides_the_json_file(tmp_path):
    write_curated(tmp_path,
                  [[[2020, '0020'], [[2019, '0019']]], [[2020, '0021'], [[2019, '0020']]]],
                  [('[2020, "0020"]', '[]'), ('[2020,"0022"]', '[[2019, "0001"], [2019,"0002"]]')])
    assert load_curated(tmp_path) == {
        (2020, '0020'): [], (2020, '0021'): [[2019, '0020']], (2020, '0022'): [[2019, '0001'], [2019, '0002']]}


def test_our_connections_are_always_to_the_previous_year():
    curated = load_curated()
    assert len(curated) > 1800
    for (year, code), previous in curated.items():
        assert isinstance(code, str) and all(y == year - 1 and isinstance(c, str) for y, c in previous), (year, code)


# The whole flows

def write_package(folder, name, rows, **types):
    DF.Flow(
        rows,
        DF.update_resource(-1, name=name, path='data/%s.csv' % name),
        *[DF.set_type(field, type=type) for field, type in types.items()],
        DF.dump_to_path(str(folder)),
    ).process()


def source_row(**kw):
    """As in the output of national-budgets: the Hebrew names, and texts"""
    row = budget_row(**kw)
    row['non_repeating'] = '1' if row['non_repeating'] else '0'
    return {source: None if row[name] is None else str(row[name]) for name, source in aggregated_yearly.FIELDS.items()}


@pytest.fixture
def paths(tmp_path, monkeypatch):
    db = tmp_path / 'db.sqlite'
    monkeypatch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s' % db)
    monkeypatch.setattr(aggregated_yearly, 'BUDGET', str(tmp_path / 'original/datapackage.json'))
    monkeypatch.setattr(aggregated_yearly, 'FIXES', str(tmp_path / 'fixes/datapackage.json'))
    monkeypatch.setattr(aggregated_yearly, 'OUTPUT', str(tmp_path / 'aggregated'))
    monkeypatch.setattr(with_extras, 'INPUT', str(tmp_path / 'aggregated/datapackage.json'))
    monkeypatch.setattr(with_extras, 'OUTPUT', str(tmp_path / 'extras'))
    monkeypatch.setattr(connected_national_budgets, 'INPUT', str(tmp_path / 'extras/datapackage.json'))
    monkeypatch.setattr(connected_national_budgets, 'OUTPUT', str(tmp_path / 'connected'))
    return tmp_path


def is_streaming(dp):
    return [(r.name, r.descriptor.get('dpp:streaming')) for r in dp.resources]


def test_flows_from_the_source_to_the_items_with_history(paths):
    write_package(paths / 'original', 'national-budget', [
        source_row(year=2019, phase=ORIGINAL),
        source_row(year=2019, phase=APPROVED, net=Decimal('2.5')),
        source_row(year=2019, phase=APPROVED, func_cls_title_2='גרעון'),
        source_row(code='21010101', year=2019, phase=APPROVED, admin_cls_title_2='בריאות'),
        source_row(year=2020, phase=APPROVED, net=Decimal('4'), non_repeating=True),
    ], **{'עבצ': 'number', 'כמות': 'number'})
    write_package(paths / 'fixes', 'budget-fixes', [
        dict(year=2020, code='00204301', net=100, gross=0, dedicated=0, commitment_allowance=0, personnel=0),
    ], net='number')

    # aggregated-yearly
    dp, _ = aggregated_yearly.flow().process()
    assert is_streaming(dp) == [('budget', True), ('immediate-children', True)]
    package, rows = read(paths / 'aggregated')
    assert (package['name'], package['title'], package['revision']) == \
        ('processed-national-budget-aggregated-yearly', 'National Budget (Processed)', '2026.07.23')
    assert [(r['name'], r['path']) for r in package['resources']] == \
        [('budget', 'data/budget.csv'), ('immediate-children', 'data/immediate-children.csv')]
    levels = ['%s_level%d' % (name, digits) for name in ('code', 'title') for digits in (2, 4, 6, 8)]
    budget, children = ([f['name'] for f in r['schema']['fields']] for r in package['resources'])
    assert budget[:9] == ['code', 'title', 'hierarchy', 'parent', 'depth', 'is_proposal', 'budget_kind_code',
                          'budget_kind_title', 'year']
    assert budget[-10:] == ['econ_cls_json', 'func_cls_json', *levels] and len(budget) == 71
    assert children == ['code', 'year', 'children', *levels]
    items = {(row['year'], row['code']): row for row in rows['budget']}
    assert list(items) == sorted(items) and len(items) == 7 + 4 + 7
    assert items['2019', '00']['net_revised'] == '4000.0'       # Without the deficit
    assert items['2020', '00204301']['net_revised'] == '4100'
    assert items['2020', '00204301']['code_level6'] == '204301'
    assert items['2020', '00']['is_proposal'] == 'False'
    assert json.loads(items['2020', '00']['non_repeating']) == [True]
    state, = [row for row in rows['immediate-children'] if (row['year'], row['code']) == ('2019', '00')]
    assert json.loads(state['children']) == [
        dict(code='0020', net_allocated=1500, net_revised=2500, title='משרד'),
        dict(code='0021', net_allocated=None, net_revised=1500, title='בריאות')] and state['code_level2'] == ''

    # with-extras
    dp, _ = with_extras.flow().process()
    assert is_streaming(dp) == [('budget', True)]
    package, rows = read(paths / 'extras')
    assert package['name'] == 'processed-national-budget-with-extras'
    assert package['title'] == 'תקציב מדינת ישראל, 1997-2026' and package['readme'].startswith('התקציב השנתי')
    resource, = package['resources']
    assert (resource['name'], resource['path']) == ('budget', 'data/budget.csv')
    assert [f['name'] for f in resource['schema']['fields']] == budget + ['children']
    assert 'primaryKey' not in resource['schema']               # Only in the table
    extras = {(row['year'], row['code']): row for row in rows['budget']}
    assert list(extras) == list(items)
    assert json.loads(extras['2019', '00']['children']) == json.loads(state['children'])
    assert extras['2019', '0020430101']['children'] == ''
    saved, key, tables = table(paths / 'db.sqlite', 'raw_budget')
    assert [(str(row['year']), row['code']) for row in saved] == list(items)
    assert key == ['code', 'year'] and tables == ['raw_budget']
    assert json.loads(saved[0]['children'])[0]['net_revised'] == 2500

    # connected-national-budgets, with our real connections (which don't have these codes)
    dp, _ = connected_national_budgets.flow().process()
    assert is_streaming(dp) == [('budget', True)]
    package, rows = read(paths / 'connected')
    assert (package['name'], package['title'], package['revision']) == \
        ('connected-national-budget', 'National Budget (Connected)', '2025.06.04.01')
    resource, = package['resources']
    assert (resource['name'], resource['path']) == ('budget', 'data/budget.csv')
    assert resource['schema']['primaryKey'] == ['code', 'year']
    fields = {f['name']: f for f in resource['schema']['fields']}
    assert list(fields) == budget + ['children', 'history', 'score']
    connected = {(row['year'], row['code']): row for row in rows['budget']}
    assert {code for year, code in connected if year == '2019'} == {'0021', '002101', '00210101', '0021010101'}
    assert len(connected) == 4 + 7
    history = json.loads(connected['2020', '00']['history'])
    assert list(history) == ['2019'] and history['2019']['net_revised'] == 4000
    assert history['2019']['code_titles'] == ['00:המדינה']
    assert float(connected['2020', '00']['net_revised']) == 4100
    assert float(connected['2020', '00']['score']) > 0
    saved, key, tables = table(paths / 'db.sqlite', 'budget')
    assert {(str(row['year']), row['code']) for row in saved} == set(connected)
    assert key == ['code', 'year'] and sorted(tables) == ['budget', 'raw_budget']
    assert json.loads([row for row in saved if row['code'] == '00'][0]['history']) == history


def test_attributes_for_the_search(paths):
    write_package(paths / 'original', 'national-budget', [source_row()])
    write_package(paths / 'fixes', 'budget-fixes', [dict(year=2020, code='00999999', net=1)])
    for pipeline in (aggregated_yearly, with_extras, connected_national_budgets):
        pipeline.flow().process()
    package, _ = read(paths / 'connected')
    found = {f['name']: {k: v for k, v in f.items() if k.startswith('es:')}
             for f in package['resources'][0]['schema']['fields']}
    keywords = {'es:itemType': 'string', 'es:keyword': True}
    texts_only = {'es:itemType': 'string', 'es:index': False}
    assert {name: attributes for name, attributes in found.items() if attributes} == {
        'code': {'es:keyword': True},
        'title': {'es:title': True},
        'hierarchy': texts_only,
        'parent': {'es:index': False},
        'func_cls_title_1': keywords,
        'func_cls_title_2': keywords,
        'admin_cls_code_0': keywords,
        'econ_cls_title_1': keywords,
        'econ_cls_title_2': keywords,
        'direction': keywords,
        'non_repeating': {'es:itemType': 'boolean'},
        'econ_cls_json': texts_only,
        'func_cls_json': texts_only,
        'children': {'es:itemType': 'object', 'es:schema': {'fields': [
            {'name': 'code', 'type': 'string', 'es:keyword': True},
            {'name': 'title', 'type': 'string', 'es:index': False},
            {'name': 'net_revised', 'type': 'number'}]}},
        'history': {'es:index': False},
        'score': {'es:score-column': True},
    }
