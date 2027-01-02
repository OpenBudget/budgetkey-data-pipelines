"""What the tests of the flows in budget/national/changes have in common"""
import csv
import json

import dataflows as DF
from sqlalchemy import create_engine, inspect, text

AMOUNTS = ['net_expense_diff', 'gross_expense_diff', 'allocated_income_diff', 'commitment_limit_diff',
           'personnel_max_diff']
# The fields of budget/national/changes/original
CHANGE_FIELDS = dict(
    year='integer', leading_item='integer', req_code='integer', req_title='string', change_code='integer',
    change_title='string', change_type_id='integer', change_type_name='string', committee_id='integer',
    budget_code='string', budget_title='string', **dict.fromkeys(AMOUNTS, 'number'), pending='boolean', date='date')


def write_package(folder, resource, fields, rows):
    """Writes the rows as a datapackage, and returns the path of its datapackage.json"""
    names = {name: None for name in fields}
    DF.Flow(
        [dict(names, **row) for row in rows],
        DF.update_resource(-1, name=resource, path='data/%s.csv' % resource),
        *[DF.set_type(name, type=type) for name, type in fields.items()],
        DF.dump_to_path(str(folder)),
    ).process()
    return str(folder / 'datapackage.json')


def read_package(folder):
    """The package, its only resource, and its rows as they're in the file"""
    package = json.loads((folder / 'datapackage.json').read_text())
    resource, = package['resources']
    with open(folder / resource['path'], newline='') as f:
        return package, resource, list(csv.DictReader(f))


def run_flow(module):
    _, package, _ = module.flow().results()
    # Without it dpp fails
    assert [r.get('dpp:streaming') for r in package.descriptor['resources']] == [True]


def read_table(url, table):
    engine = create_engine(url)
    with engine.connect() as connection:
        rows = [dict(row._mapping) for row in connection.execute(text('select * from "%s"' % table))]
        return rows, inspect(connection).get_pk_constraint(table)['constrained_columns']


def tables(url):
    return sorted(inspect(create_engine(url)).get_table_names())
