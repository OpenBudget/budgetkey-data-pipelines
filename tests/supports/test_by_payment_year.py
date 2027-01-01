import json
from decimal import Decimal

import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.supports import by_payment_year
from datapackage_pipelines_budgetkey.pipelines.supports.by_payment_year import totals
from .run_flow import check_table_stays_when_files_fail, run_flow

TYPES = dict(year_requested='integer', supporting_ministry='string', request_type='string', year_paid='integer',
             budget_code='string', support_title='string', recipient='string', recipient_entity_id='string',
             amount_approved='number', amount_paid='number', amount_advance='number', amount_total='number',
             entity_id='string', entity_name='string', entity_kind='string')


def support(**values):
    return dict(dict(
        year_requested=2019, supporting_ministry='משרד א', request_type='בקשת תמיכה', year_paid=2020,
        budget_code='0020670142', support_title='תמיכה', recipient='עמותה לדוגמה', recipient_entity_id='1',
        amount_approved=Decimal('100'), amount_paid=Decimal('10.50'), amount_advance=Decimal('0'),
        amount_total=Decimal('10.50'), entity_id='580000001', entity_name='עמותה', entity_kind='association',
    ), **values)


def run(*rows):
    rows, package, _ = DF.Flow(
        rows,
        DF.update_resource(-1, name='supports'),
        *[DF.set_type(name, type=type) for name, type in TYPES.items()],
        totals(),
    ).results()
    assert [r.name for r in package.resources] == ['supports']
    return rows[0]


def test_sums_the_payments_of_each_year():
    rows = run(
        support(year_requested=2018, supporting_ministry='משרד ב', support_title='תקנה', recipient_entity_id='2',
                amount_approved=Decimal('50'), amount_paid=Decimal('1'), amount_advance=Decimal('2'),
                amount_total=Decimal('3')),
        support(),
        support(amount_approved=None, amount_paid=None, amount_advance=None, amount_total=None),
        support(year_paid=2021),
    )
    assert len(rows) == 2
    row = next(row for row in rows if row['year_paid'] == 2020)
    assert sorted(row.pop('years_requested')) == [2018, 2019]
    assert sorted(row.pop('supporting_ministry')) == ['משרד א', 'משרד ב']
    assert row == dict(
        budget_code='0020670142', year_paid=2020, recipient='עמותה לדוגמה', request_type='בקשת תמיכה',
        entity_id='580000001', entity_name='עמותה', entity_kind='association',
        support_title='תקנה', recipient_entity_id='2',     # The last ones in the alphabet
        amount_approved=Decimal('150'), amount_paid=Decimal('11.50'), amount_advance=Decimal('2'),
        amount_total=Decimal('13.50'))


def test_each_part_of_the_key_makes_a_row():
    assert len(run(
        support(),
        support(budget_code='0020670143'),
        support(year_paid=2021),
        support(recipient='עמותה אחרת'),
        support(request_type='הקצבה'),
    )) == 5


def test_requests_without_payments():
    nothing = dict(year_paid=None, amount_paid=None, amount_advance=None, amount_total=None,
                   entity_id=None, entity_name=None, entity_kind=None)
    row, = run(support(**nothing), support(**dict(nothing, year_requested=2018)))
    assert (row['year_paid'], row['amount_paid'], row['amount_total'], row['entity_id']) == (None, None, None, None)
    assert row['amount_approved'] == Decimal('200')


def test_a_missing_value_does_not_replace_a_known_one():
    row, = run(support(), support(entity_id=None, amount_paid=None))
    assert (row['entity_id'], row['amount_paid']) == ('580000001', Decimal('10.50'))


def test_the_pipeline_from_end_to_end(tmp_path, monkeypatch):
    keyword = {'type': 'string', 'es:keyword': True}
    package, written, file_rows, table_rows, db = run_flow(
        by_payment_year, 'supports_by_payment_year',
        [support(), support(year_requested=2018), support(year_paid=None, amount_paid=None, entity_id=None)],
        dict(TYPES, budget_code=keyword, entity_id=keyword), tmp_path, monkeypatch)

    assert (written['name'], written['title']) == ('all-supports', 'All support data, aggregated by payment year')
    assert package['resources'][0]['dpp:streaming'] is True     # Without it, dpp fails
    resource, = written['resources']
    assert (resource['name'], resource['path']) == ('supports', 'data/supports.csv')
    assert [f['name'] for f in resource['schema']['fields'] if f.get('es:keyword')] == ['budget_code', 'entity_id']

    assert len(file_rows) == 2
    row = next(row for row in file_rows if row['year_paid'])
    assert (row['year_paid'], float(row['amount_paid']), float(row['amount_approved'])) == ('2020', 21, 200)
    assert json.loads(row['supporting_ministry']) == ['משרד א']
    assert sorted(json.loads(row['years_requested'])) == [2018, 2019]
    row = next(row for row in file_rows if not row['year_paid'])
    assert (row['amount_paid'], row['entity_id'], float(row['amount_approved'])) == ('', '', 100)

    assert len(table_rows) == 2
    row = next(row for row in table_rows if row['year_paid'])
    assert (row['year_paid'], row['amount_paid'], row['amount_approved']) == (2020, 21, 200)
    assert json.loads(row['supporting_ministry']) == ['משרד א']
    assert [name for name, in db.execute("select name from sqlite_master where type = 'table'")] \
        == ['supports_by_payment_year']
    index, = db.execute('pragma index_list(supports_by_payment_year)')
    assert [column['name'] for column in db.execute('pragma index_info("%s")' % index['name'])] == ['budget_code']


def test_the_table_stays_when_the_files_fail(tmp_path, monkeypatch):
    check_table_stays_when_files_fail(by_payment_year, 'supports_by_payment_year', [support()], TYPES, tmp_path, monkeypatch)
