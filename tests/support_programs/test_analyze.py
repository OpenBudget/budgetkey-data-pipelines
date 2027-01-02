import json
from decimal import Decimal

import dataflows as DF
import pytest
from dataflows.processors.dumpers.to_path import PathDumper

from datapackage_pipelines_budgetkey.pipelines.support_programs import analyze
from tests.supports.chain_helpers import (
    attributes, connect, key_columns, read_package, table_names, table_rows, write_package)

TABLE = 'support_programs'
TYPES = dict(program_key='string', support_title='string', supporting_ministry='string', request_type='string',
             year_requested='integer', amount_approved='number', amount_paid='number', entity_id='string',
             entity_name='string', entity_kind='string', resolved_budget_codes='array')


def codes(*years, code='0020670142', title='תקנה'):
    return [dict(year=year, code=code, title=title, doc_id='budget/%s/%d' % (code, year)) for year in years]


def support(**values):
    return dict(dict(
        program_key='p1', support_title='תמיכה', supporting_ministry='משרד א', request_type='הקצבות',
        year_requested=2019, amount_approved=Decimal('100'), amount_paid=Decimal('50'),
        entity_id='580000001', entity_name='עמותה', entity_kind='association',
        resolved_budget_codes=codes(2019),
    ), **values)


def programs(*rows):
    rows, _, _ = DF.Flow(
        rows,
        DF.update_resource(-1, name='supports'),
        *[DF.set_type(name, type=type) for name, type in TYPES.items()],
        analyze.analyze(),
    ).results()
    return json.loads(json.dumps(rows[0], default=float))       # As it's written: no tuples and only text as keys


def test_sums_the_supports_of_a_program():
    row, = programs(
        support(),
        support(entity_id='580000002', entity_name='עמותה ב', amount_approved=Decimal('300'), amount_paid=Decimal('300')),
        support(year_requested=2020, amount_approved=Decimal('400'), amount_paid=Decimal('400')),
        support(entity_id='500000001', entity_name='עירייה', entity_kind='municipality', year_requested=2022,
                amount_approved=Decimal('200'), amount_paid=Decimal('0')),
    )
    assert row == dict(
        program_key='p1', title='תמיכה', supporting_ministry='משרד א', request_type='הקצבות',
        total_entities=3, total_entity_kinds=2, total_approved=1000, total_paid=750,
        average_utilization=pytest.approx((0.75 + 1 + 0) / 3),      # Of the entities
        per_year={
            '2019': dict(approved=400, paid=350, average_utilization=0.75),
            '2020': dict(approved=400, paid=400, average_utilization=1),
            '2022': dict(approved=200, paid=0, average_utilization=0),
        },
        min_year=2019, max_year=2022, year_range='2019-2022', year_span=4,
        all_titles=[[2019, 2022, 'תמיכה']],
        all_supporting_ministries=[[2019, 2022, 'משרד א']],
        budget_codes=[[2019, '0020670142', 'תקנה', 'budget/0020670142/2019']],
        entity_kinds=[
            dict(kind='association', count=3, total_approved=800, total_paid=750,
                 per_year={'2019': dict(approved=400, paid=350, utilization=0.875),
                           '2020': dict(approved=400, paid=400, utilization=1)},
                 average_utilization=0.9375, pct=0.75, pct_approved=0.8, pct_paid=1),
            dict(kind='municipality', count=1, total_approved=200, total_paid=0,
                 per_year={'2022': dict(approved=200, paid=0, utilization=0)},
                 average_utilization=0, pct=0.25, pct_approved=0.2, pct_paid=0),
        ],
        recipients=[    # By the amount that was paid
            dict(id='580000001', name='עמותה', kind='association', total_approved=500, total_paid=450,
                 per_year={'2019': dict(approved=100, paid=50, utilization=0.5),
                           '2020': dict(approved=400, paid=400, utilization=1)},
                 average_utilization=0.75),
            dict(id='580000002', name='עמותה ב', kind='association', total_approved=300, total_paid=300,
                 per_year={'2019': dict(approved=300, paid=300, utilization=1)}, average_utilization=1),
            dict(id='500000001', name='עירייה', kind='municipality', total_approved=200, total_paid=0,
                 per_year={'2022': dict(approved=200, paid=0, utilization=0)}, average_utilization=0),
        ],
        score=1.5,      # 1 + 1000 thousandths / the square root of 4 years
    )


def test_one_row_for_each_program():
    rows = programs(support(program_key='p2'), support(), support(program_key=None),
                    support(program_key='p2', year_requested=2020))
    assert [(r['program_key'], r['total_approved'], r['year_range'], r['year_span']) for r in rows] \
        == [('p1', 100, '2019', 1), ('p2', 200, '2019-2020', 2)]


def test_no_programs():
    assert programs(support(program_key=None)) == []


def test_the_names_are_of_the_last_year():
    row, = programs(
        support(year_requested=2021, support_title='שם חדש', supporting_ministry='משרד ב', request_type='תמיכה',
                resolved_budget_codes=codes(2020, 2021, title='חדשה')),
        support(year_requested=2018, support_title='שם ישן'),
        support(year_requested=2019, support_title='שם ישן', resolved_budget_codes=codes(2019)),
    )
    assert (row['title'], row['supporting_ministry'], row['request_type']) == ('שם חדש', 'משרד ב', 'תמיכה')
    assert row['all_titles'] == [[2018, 2019, 'שם ישן'], [2021, 2021, 'שם חדש']]
    assert row['all_supporting_ministries'] == [[2018, 2019, 'משרד א'], [2021, 2021, 'משרד ב']]
    assert [(year, title) for year, _, title, _ in row['budget_codes']] \
        == [(2019, 'תקנה'), (2020, 'חדשה'), (2021, 'חדשה')]


def test_recipients_that_are_not_known_entities():
    row, = programs(support(entity_id=None, entity_name=None, entity_kind=None), support(entity_kind=None))
    assert [(r['id'], r['kind']) for r in row['recipients']] == [('580000001', 'other')]
    assert (row['total_entities'], row['total_approved']) == (1, 200)
    assert [(k['kind'], k['count']) for k in row['entity_kinds']] == [('other', 2)]


def test_missing_amounts_and_ministry():
    row, = programs(support(amount_approved=None, amount_paid=None, supporting_ministry=None,
                            resolved_budget_codes=[]))
    assert (row['total_approved'], row['total_paid'], row['average_utilization'], row['score']) == (0, 0, None, 1)
    assert (row['supporting_ministry'], row['all_supporting_ministries'], row['budget_codes']) == (None, [], [])
    assert row['per_year'] == {'2019': dict(approved=0, paid=0, average_utilization=None)}
    recipient, = row['recipients']
    assert (recipient['average_utilization'], recipient['per_year']['2019']['utilization']) == (None, None)
    kind, = row['entity_kinds']
    assert (kind['average_utilization'], kind['pct'], kind['pct_approved'], kind['pct_paid']) == (None, 1, 0, 0)


def prepare(tmp_path, monkeypatch, *rows):
    write_package(tmp_path / 'input', rows, TYPES)
    monkeypatch.setattr(analyze, 'INPUT', str(tmp_path / 'input' / 'datapackage.json'))
    monkeypatch.setattr(analyze, 'OUTPUT', str(tmp_path / 'output'))
    return connect(tmp_path, monkeypatch, TABLE)


def test_the_pipeline_from_end_to_end(tmp_path, monkeypatch):
    rows = [support(program_key='p2', amount_paid=Decimal('0.1')), support(), support(year_requested=2020),
            support(program_key=None)]
    db = prepare(tmp_path, monkeypatch, *rows)
    package, _ = analyze.flow().process()
    assert package.descriptor['resources'][0]['dpp:streaming'] is True      # Without it, dpp fails

    written, file_rows = read_package(tmp_path / 'output')
    assert (written['name'], written['title'], written['revision']) \
        == ('all-support-programs', 'All support programs with analyzed data', '2025-29-07-01')
    resource, = written['resources']
    assert (resource['name'], resource['path']) == ('support_programs', 'data/supports.csv')
    assert resource['schema']['primaryKey'] == ['program_key']
    hidden = {'es:index': False, 'es:itemType': 'object'}
    assert list(attributes(written).items()) == [
        ('program_key', {}),
        ('title', {'es:title': True}),
        ('supporting_ministry', {'es:keyword': True}),
        ('request_type', {'es:keyword': True}),
        *[(name, {}) for name in ('total_entities', 'total_entity_kinds', 'total_approved', 'total_paid',
                                  'average_utilization')],
        ('per_year', {'es:index': False}),
        *[(name, {}) for name in ('min_year', 'max_year', 'year_range', 'year_span')],
        ('all_titles', {'es:itemType': 'string'}),
        ('all_supporting_ministries', {'es:itemType': 'string'}),
        ('budget_codes', hidden),
        ('entity_kinds', hidden),
        ('recipients', hidden),
        ('score', {}),
    ]

    assert table_names(db) == [TABLE]
    assert key_columns(db, TABLE) == ['program_key']
    assert 'program_key' in [c['name'] for i in db.execute('pragma index_list(%s)' % TABLE).fetchall() if i['origin'] == 'c'
                             for c in db.execute('pragma index_info("%s")' % i['name'])]
    expected = programs(*rows)
    assert [e['program_key'] for e in expected] == ['p1', 'p2']
    nested = ('per_year', 'all_titles', 'all_supporting_ministries', 'budget_codes', 'entity_kinds', 'recipients')
    for actual in (file_rows, table_rows(db, TABLE)):
        assert [{k: json.loads(v) if k in nested else str(v) for k, v in row.items()} for row in actual] \
            == [{k: v if k in nested else str(v) for k, v in row.items()} for row in expected]


def test_the_table_stays_when_the_files_fail(tmp_path, monkeypatch):
    db = prepare(tmp_path, monkeypatch, support())

    def fail(*_):
        raise OSError('No space left')

    monkeypatch.setattr(PathDumper, 'write_file_to_output', fail)
    with pytest.raises(Exception, match='No space left'):
        analyze.flow().process()
    assert [c['name'] for c in db.execute('pragma table_info(%s)' % TABLE)] == ['old']
