from decimal import Decimal

import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.supports.supports_by_entity import totals


def support(entity_id, requested, paid, total, amount):
    return dict(entity_id=entity_id, entity_name='שם ' + entity_id if entity_id else None,
                entity_kind='association' if entity_id else None,
                year_requested=requested, year_paid=paid, amount_total=total, amount_supports=amount)


def run(rows):
    fields = dict(entity_id='string', entity_name='string', entity_kind='string', year_requested='integer',
                  year_paid='integer', amount_total='number', amount_supports='number')
    rows, package, _ = DF.Flow(
        rows,
        DF.update_resource(-1, name='supports'),
        *[DF.set_type(name, type=type) for name, type in fields.items()],
        totals(),
    ).results()
    assert [r.name for r in package.resources] == ['supports-by-entity']
    return {row['id']: row for row in rows[0]}


def test_sums_and_years_of_each_entity():
    rows = run([
        support('580000001', 2019, 2020, Decimal('100.50'), Decimal('0')),
        support('580000002', 2021, 2021, Decimal('7'), Decimal('7')),
        support('580000001', 2018, 2023, Decimal('50'), Decimal('50')),
    ])
    assert len(rows) == 2
    assert rows['580000001'] == dict(
        id='580000001', name='שם 580000001', kind='association', min_year=2018, max_year=2023,
        amount=Decimal('50'), amount_supports=Decimal('50'),
        amount_alltime=Decimal('150.50'), amount_supports_alltime=Decimal('150.50'))


def test_missing_amounts_and_years():
    rows = run([
        support('580000001', 2019, None, None, None),
        support('580000001', 2020, None, None, Decimal('3')),
    ])
    row = rows['580000001']
    assert (row['min_year'], row['max_year']) == (2019, None)
    assert (row['amount'], row['amount_alltime']) == (Decimal('3'), None)
