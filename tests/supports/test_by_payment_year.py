from decimal import Decimal

import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.supports.by_payment_year import totals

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
