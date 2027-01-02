"""The budget items with their history: the same item in earlier years, also when its code changed or it was split.

An item that continues in the next year isn't in the output, only in the history of its successor. So there's a row for
each item in its last year.
"""
import datetime
import itertools
import json
import logging
import os

import dataflows as DF
from fuzzywuzzy import fuzz

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

FOLDER = os.path.dirname(__file__)
INPUT = '/var/datapackages/budget/national/processed/with-extras/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/processed/connected-items'

# An item that has none of these was never used, and isn't connected to others
AMOUNTS = ['net_allocated', 'gross_allocated', 'net_revised', 'gross_revised', 'commitment_allowance_allocated',
           'commitment_allowance_revised', 'net_executed']

CHILDREN_SCHEMA = {
    'fields': [
        {'name': 'code', 'type': 'string', 'es:keyword': True},
        {'name': 'title', 'type': 'string', 'es:index': False},
        {'name': 'net_revised', 'type': 'number'},
    ]
}
KEYWORDS = {'es:itemType': 'string', 'es:keyword': True}
SEARCH_ATTRIBUTES = {
    'title': {'es:title': True},
    'admin_cls_code_0': KEYWORDS,
    'code': {'es:keyword': True},
    'direction': KEYWORDS,
    'econ_cls_title_.*': KEYWORDS,
    '.*_cls_json': {'es:index': False, 'es:itemType': 'string'},
    'func_cls_title_.*': KEYWORDS,
    'hierarchy': {'es:itemType': 'string', 'es:index': False},
    'non_repeating': {'es:itemType': 'boolean'},
    'children': {'es:itemType': 'object', 'es:schema': CHILDREN_SCHEMA},
    'parent': {'es:index': False},
    'history': {'es:index': False},
}


def similar(s1, s2):
    return fuzz.partial_ratio(s1, s2) > 80


def load_curated(folder=FOLDER):
    """{(year, code): [[previous year, code], ...]} of the connections that we wrote by hand. The sheet overrides the
    JSON file, and an empty list means that the item is new"""
    with open(os.path.join(folder, 'budget_conversions.json')) as f:
        rows = json.load(f)
    sheet = DF.Flow(
        DF.load(os.path.join(folder, 'budget_conversions.xlsx'), sheet='Curated', headers=1, force_strings=True),
        DF.set_type('current', type='array'),
        DF.set_type('previous', type='array'),
    ).results()[0][0]
    rows += [(row['current'], row['previous']) for row in sheet]
    return {tuple(current): previous for current, previous in rows}


def find_previous(row, last_year, curated):
    """The items of last year that this item continues, or an empty list. `last_year` is {code: item, as JSON}"""
    found = []
    children = row['children']
    was_used = any(row.get(name) for name in AMOUNTS) or row['code'].endswith('99')
    look_for = [(row['code'], row['title'])]
    while look_for:
        code, title = look_for.pop(0)

        previous = curated.get((row['year'], code))
        if previous is not None:
            if not previous:
                return []
            for year, previous_code in previous:
                assert year == row['year'] - 1
                if previous_code in last_year:
                    found.append(json.loads(last_year[previous_code]))
                else:
                    logging.warning('%d/%s: Failed to find curated item %s/%s', row['year'], code, year, previous_code)
            if found:
                continue

        if not was_used and not row['code'].startswith('C'):
            return []

        if code in last_year:
            item = json.loads(last_year[code])
            if similar(title, item['title']):
                found.append(item)
                continue

        if not children:
            return []
        # Maybe it's new, but all its children are not
        look_for.extend((child['code'], child['title']) for child in children)
        children = None
    return found


def add_to_year(total, item):
    """Adds the amounts of an item, or of a year in its history, to a year in the history of its successor"""
    for name, value in item.items():
        if name != 'year' and isinstance(value, (int, float)):
            total[name] = total.get(name, 0) + value
    titles = ['%s:%s' % (item['code'], item['title'])] if 'code' in item else item['code_titles']
    total['code_titles'] = sorted({*total.get('code_titles', []), *titles})


def history_of(previous):
    history = {}
    for item in previous:
        for year, past in item['history'].items():
            add_to_year(history.setdefault(year, {}), past)
        add_to_year(history.setdefault(str(item['year']), {}), item)
    return history


def connect_items(rows, curated):
    last_year = {}      # {code: item}. The items are JSON texts, as with their history they take a lot of memory
    for year, year_rows in itertools.groupby(rows, lambda row: row['year']):
        this_year = {}
        continued = set()
        for row in year_rows:
            row = json.loads(json.dumps(row, default=float))    # The amounts are Decimals
            previous = {item['code']: item for item in find_previous(row, last_year, curated)}
            continued.update(previous)
            row['history'] = history_of(previous.values())
            this_year[row['code']] = json.dumps(row, sort_keys=True)
        logging.info('%d: %d items, %d items of last year continue', year, len(this_year), len(continued))
        yield from (json.loads(item) for code, item in sorted(last_year.items()) if code not in continued)
        last_year = this_year
    yield from (json.loads(item) for _, item in sorted(last_year.items()))


def connect(curated):
    def func(package):
        resource, = package.pkg.descriptor['resources']
        fields = resource['schema']['fields'] + [{'name': 'history', 'type': 'object'}]
        package.pkg.descriptor['resources'] = [dict(name='budget', path='data/budget.csv', schema=dict(fields=fields))]
        yield package.pkg
        for rows in package:
            yield connect_items(rows, curated)

    return func


def score(row, this_year=None):
    """For the order of the search results: by the amount, and half of it for every 3 years that passed"""
    this_year = this_year or datetime.date.today().year
    value = max(1, (row['net_revised'] or 0) / 1000) / 2 ** ((max(1, this_year - row['year']) - 1) / 3)
    if row['code'].startswith(('0000', 'C8')):      # Income
        value /= 2
    return value


def connected_national_budgets(curated):
    return DF.Flow(
        connect(curated),
        DF.add_field('score', 'number', lambda row: score(row), **{'es:score-column': True}),
        DF.set_primary_key(['code', 'year']),
        *[DF.set_type(name, **attributes) for name, attributes in SEARCH_ATTRIBUTES.items()],
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='budget'),
        connected_national_budgets(load_curated()),
        DF.update_package(
            name='connected-national-budget',
            title='National Budget (Connected)',
            revision='2025.06.04.01',
        ),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({'budget': {'resource-name': 'budget'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
