from decimal import Decimal

import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.supports.by_request_year import payment, score, short_id, totals

CODES = [dict(code='0020670142', year=2019, title='תקנה', doc_id='budget/0020670142/2019')]
TYPES = dict(year_requested='integer', supporting_ministry='string', request_type='string', year_paid='integer',
             budget_code='string', support_title='string', recipient='string', recipient_entity_id='string',
             amount_approved='number', amount_paid='number', amount_advance='number', amount_total='number',
             program_key='string', resolved_budget_codes='array', entity_id='string', entity_name='string',
             entity_kind='string')


def support(**values):
    return dict(dict(
        year_requested=2019, supporting_ministry='משרד א', request_type='בקשת תמיכה', year_paid=2020,
        budget_code='0020670142', support_title='תמיכה', recipient='עמותה לדוגמה', recipient_entity_id='1',
        amount_approved=Decimal('5000'), amount_paid=Decimal('10.50'), amount_advance=Decimal('0'),
        amount_total=Decimal('10.50'), program_key='p1', resolved_budget_codes=CODES,
        entity_id='580000001', entity_name='עמותה', entity_kind='association',
    ), **values)


def results(*rows):
    rows, package, _ = DF.Flow(
        rows,
        DF.update_resource(-1, name='supports'),
        *[DF.set_type(name, type=type) for name, type in TYPES.items()],
        totals(),
    ).results()
    return rows[0], package


def run(*rows):
    return results(*rows)[0]


def test_collects_the_payments_of_a_request():
    row, = run(
        support(),
        support(year_paid=2022, supporting_ministry='משרד ב', amount_approved=Decimal('4000'),
                amount_paid=Decimal('7'), amount_total=Decimal('8')),
        support(year_paid=2021, supporting_ministry='משרד ג', amount_paid=Decimal('1'), amount_total=Decimal('1')),
    )
    payments = row.pop('payments')
    assert [(p['year_paid'], p['amount_paid']) for p in payments] == [(2020, 10.5), (2022, 7.0), (2021, 1.0)]
    assert row == dict(
        program_key='p1', budget_code='0020670142', year_requested=2019, recipient_key='1', support_title='תמיכה',
        recipient='עמותה לדוגמה', recipient_entity_id='1', request_type='בקשת תמיכה', resolved_budget_codes=CODES,
        entity_id='580000001', entity_name='עמותה', entity_kind='association',
        supporting_ministry='משרד ג',       # Of the last row, like last_payment_amount
        last_payment_amount=Decimal('1'), last_payment_year=2022,
        amount_approved=Decimal('5000'), amount_paid=Decimal('18.50'), amount_total=Decimal('19.50'),
        short_id='580000001', score=Decimal('5'))


def test_each_part_of_the_key_makes_a_row():
    assert len(run(
        support(),
        support(program_key='p2'),
        support(budget_code='0020670143'),
        support(year_requested=2018),
        support(recipient_entity_id='2'),       # Also when it's the same entity
        support(support_title='תמיכה אחרת'),
    )) == 6


def test_requests_without_payments():
    row, = run(support(year_paid=None, amount_paid=None, amount_advance=None, amount_total=None,
                       program_key=None, entity_id=None, entity_name=None, entity_kind=None))
    assert (row['amount_paid'], row['last_payment_year'], row['last_payment_amount']) == (None, None, None)
    assert (row['program_key'], row['recipient_key'], row['short_id']) == (None, '1', 'mvth-ldvgmh')
    assert [(p['year_paid'], p['amount_paid']) for p in row['payments']] == [(None, None)]


def test_payment_has_plain_numbers():
    assert payment(support(amount_total=None)) == dict(
        amount_advance=0.0, amount_approved=5000.0, amount_paid=10.5, amount_total=None, recipient_entity_id='1',
        resolved_budget_codes=CODES, support_title='תמיכה', supporting_ministry='משרד א', year_paid=2020)
    assert type(payment(support())['amount_paid']) is float


def test_short_id():
    assert short_id(dict(entity_id=' 580000001 ', recipient='x')) == '580000001'
    assert short_id(dict(entity_id=None, recipient='Some Association, ltd')) == 'Some-Association-ltd'
    assert len(short_id(dict(entity_id='', recipient='a' * 50))) == 32


def test_score():
    assert score(dict(amount_approved=Decimal('2500'))) == Decimal('2.5')
    assert [score(dict(amount_approved=x)) for x in (None, Decimal('0'), Decimal('999'), Decimal('-5000'))] == [1] * 4


def test_what_the_search_needs():
    _, package = results(support())
    resource, = package.descriptor['resources']
    fields = {f['name']: f for f in resource['schema']['fields']}
    assert resource['name'] == 'supports'
    assert resource['schema']['primaryKey'] == ['budget_code', 'year_requested', 'recipient_key', 'support_title']
    assert fields['support_title']['es:title'] is True
    assert fields['score']['es:score-column'] is True
    assert fields['short_id']['es:index'] is False
    assert (fields['payments']['type'], fields['payments']['es:itemType'], fields['payments']['es:index']) \
        == ('array', 'object', False)
