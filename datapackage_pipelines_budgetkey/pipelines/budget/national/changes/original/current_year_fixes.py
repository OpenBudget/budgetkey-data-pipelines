"""The total of the approved changes of each budget item in the current year"""
import dataflows as DF

INPUT = '/var/datapackages/budget/national/changes/original/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/changes/current-year-fixes'

YEAR = 2026
AMOUNTS = {
    'net': ['net_expense_diff'],
    'gross': ['gross_expense_diff'],
    'dedicated': ['allocated_income_diff'],
    'commitment_allowance': ['commitment_limit_diff'],
    'personnel': ['personnel_max_diff'],
}


def totals():
    return DF.Flow(
        DF.filter_rows(lambda row: row['year'] == YEAR and not row['pending']),
        DF.concatenate(dict(year=[], code=['budget_code'], **AMOUNTS), dict(name='budget-fixes')),
        DF.join_with_self('budget-fixes', ['year', 'code'], dict(
            year=None,
            code=None,
            **{name: dict(aggregate='sum') for name in AMOUNTS},
        )),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='national-budget-changes'),
        totals(),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
