from datetime import datetime
from decimal import Decimal

import dataflows as DF
import pytest

from datapackage_pipelines_budgetkey.processors.limit_last_years import get_min_year, limit_last_years

NOW = datetime(2027, 1, 1)      # The first year that counts is 2023


def run(*steps):
    rows, package, _ = DF.Flow(*steps).results()
    return rows, [{f['name']: f for f in r.descriptor['schema']['fields']} for r in package.resources]


@pytest.mark.parametrize('now,min_year', [
    (datetime(2026, 7, 1), 2022),       # Still in the previous year, 26 weeks before
    (datetime(2026, 7, 2), 2023),
    (datetime(2026, 12, 31), 2023),
    (datetime(2027, 1, 1), 2023),
])
def test_a_year_is_replaced_in_july(now, min_year):
    assert get_min_year(now) == min_year


def test_amounts():
    rows, fields = run(
        [dict(year=year, paid=Decimal(7)) for year in (2022, 2023, 2027)] + [dict(year=None, paid=Decimal(7))],
        limit_last_years('year', 'amount', amount_column='paid', now=NOW))
    assert [row['amount'] for row in rows[0]] == [0, 7, 7, 0]
    assert list(fields[0]) == ['year', 'paid', 'amount']
    assert fields[0]['amount']['type'] == 'number'


def test_written_file(tmp_path):
    DF.Flow([dict(year=2026, paid=Decimal('7.25')), dict(year=2001, paid=Decimal('7.25'))],
            limit_last_years('year', 'amount', amount_column='paid', now=NOW),
            DF.dump_to_path(str(tmp_path))).process()
    rows, _, _ = DF.Flow(DF.load(str(tmp_path / 'datapackage.json'))).results()
    assert [row['amount'] for row in rows[0]] == [Decimal('7.25'), 0]


def test_a_missing_amount_stays_missing():
    rows, _ = run([dict(year=2026, paid=Decimal(1)), dict(year=2026, paid=None)],
                  limit_last_years('year', 'amount', amount_column='paid', now=NOW))
    assert [row['amount'] for row in rows[0]] == [1, None]


def test_as_bool():
    rows, fields = run([dict(year=year) for year in (2022, 2023, None)],
                       limit_last_years('year', 'is_new', as_bool=True, now=NOW))
    assert [row['is_new'] for row in rows[0]] == [False, True, False]
    assert fields[0]['is_new']['type'] == 'boolean'


def test_only_the_first_schema_changes_but_all_the_rows_do():
    rows, fields = run([dict(year=2026)], [dict(year=2020)], limit_last_years('year', 'is_new', as_bool=True, now=NOW))
    assert rows == [[dict(year=2026, is_new=True)], [dict(year=2020, is_new=False)]]
    assert [list(f) for f in fields] == [['year', 'is_new'], ['year']]


def test_the_date_is_todays_by_default():
    this_year = datetime.now().year
    rows, _ = run([dict(year=this_year), dict(year=this_year - 5)], limit_last_years('year', 'is_new', as_bool=True))
    assert [row['is_new'] for row in rows[0]] == [True, False]
