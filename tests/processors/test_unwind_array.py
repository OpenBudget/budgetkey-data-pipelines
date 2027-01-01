from datetime import date
from decimal import Decimal

import dataflows as DF

from datapackage_pipelines_budgetkey.processors.unwind_array import unwind_array


def rows():
    return [dict(id=1, districts=['north', 'south']), dict(id=2, districts=[]), dict(id=3, districts=None),
            dict(id=4, districts=['north'])]


def test_a_row_for_each_item():
    results, package, _ = DF.Flow(
        rows(),
        unwind_array('districts', 'district'),
    ).results()
    # Without the organisations that have no districts
    assert results[0] == [dict(id=1, district='north'), dict(id=1, district='south'), dict(id=4, district='north')]
    assert [(f.name, f.type) for f in package.resources[0].schema.fields] == [('id', 'integer'), ('district', 'string')]


def test_type_of_the_items():
    _, package, _ = DF.Flow(
        [dict(id=1, years=[2025, 2026])],
        DF.set_type('years', **{'es:itemType': 'integer'}),
        unwind_array('years', 'year'),
    ).results()
    assert package.resources[0].schema.get_field('year').type == 'integer'


def test_next_steps_can_change_the_rows():
    def remove_id(row):
        row['label'] = '%s-%s' % (row.pop('id'), row['district'])

    results, _, _ = DF.Flow(
        rows(),
        unwind_array('districts', 'district'),
        DF.add_field('label', 'string'),
        remove_id,
        DF.delete_fields(['id']),
    ).results()
    assert [row['label'] for row in results[0]] == ['1-north', '1-south', '4-north']


def test_other_resources_stay_as_they_are():
    results, package, _ = DF.Flow(rows(), rows(), unwind_array('districts', 'district', resource='res_2')).results()
    assert results[0] == rows()
    assert len(results[1]) == 3
    assert [[f.name for f in r.schema.fields] for r in package.resources] == [['id', 'districts'], ['id', 'district']]


def test_items_that_are_objects():
    payments = [dict(executed=Decimal('1.5'), day=date(2026, 3, 1)), dict(executed=None, day=None)]
    results, _, _ = DF.Flow(
        [dict(id=1, payments=payments)],
        DF.set_type('payments', **{'es:itemType': 'object'}),
        unwind_array('payments', 'payment'),
    ).results()
    assert results[0] == [dict(id=1, payment=payments[0]), dict(id=1, payment=payments[1])]
