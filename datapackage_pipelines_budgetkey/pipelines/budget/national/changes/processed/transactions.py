"""Finds which change requests of different offices belong to one transaction.

Money often moves between offices through the general reserve (item 47): one request moves it from an office to the
reserve, and others from the reserve to other offices. There's nothing in the data that connects them, so this looks for
requests of the same date whose changes in the reserve add up to zero.
"""
import itertools
import json
import logging
import os

import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = '/var/datapackages/budget/national/changes/original/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/changes/transactions'
# The groups that were found in previous runs, by date. Without it the search is slow, and can also end differently
CACHE = '/var/datapackages/budget/national/changes/transactions/cache.json'
TABLE = 'raw_budget_changes_transactions'

RESERVE = '0047'
MAX_GROUP = 6
KEY = ['year', 'leading_item', 'req_code']
AMOUNTS = ['net_expense_diff', 'gross_expense_diff', 'allocated_income_diff', 'commitment_limit_diff',
           'personnel_max_diff']


def load_cache():
    if os.path.exists(CACHE):
        with open(CACHE) as f:
            return json.load(f)
    return {}


def save_cache(cache):
    os.makedirs(os.path.dirname(CACHE), exist_ok=True)
    with open(CACHE, 'w') as f:
        f.write(json.dumps(cache))


def request_id(change):
    return '%d/%02d-%03d' % tuple(change[name] for name in KEY)


def date_kind(change):
    """Only changes with the same value can be in one transaction"""
    if change['date'] is not None:
        return change['date'].isoformat()
    return 'pending' if change['pending'] else change['request']


def complete_group(group, items, used, missing):
    """Adds `missing` items to the group, each of another office, so that all the amounts add up to zero. Returns the
    indexes of the whole group, or None"""
    offices = {items[i]['leading_item'] for i in group}
    candidates = (i for i in range(group[-1] + 1, len(items) - missing + 1)
                  if i not in used and items[i]['leading_item'] not in offices)
    if missing > 1:
        for i in candidates:
            found = complete_group(group + [i], items, used, missing - 1)
            if found:
                return found
    else:
        needed = [(name, -sum(items[i][name] for i in group)) for name in AMOUNTS]
        for i in candidates:
            if all(items[i][name] == amount for name, amount in needed):
                return group + [i]
    return None


def find_groups_of_size(items, size):
    """The groups that were found, and the items that are left"""
    groups = []
    used = set()
    for i in range(len(items) - size + 1):
        if i not in used:
            group = complete_group([i], items, used, size - 1)
            if group:
                used.update(group)
                groups.append([items[j] for j in group])
    return groups, [item for i, item in enumerate(items) if i not in used]


def find_groups(changes, cache):
    """Lists of the requests of each transaction. Adds the new ones to the cache"""
    changes = [c for c in changes if c['leading_item'] != 47]
    reserve = [c for c in changes if c['budget_code'].startswith(RESERVE) and any(c[name] for name in AMOUNTS)]

    for request in sorted({c['request'] for c in changes} - {c['request'] for c in reserve}):
        yield [request]

    for kind, items in itertools.groupby(reserve, date_kind):
        items = list(items)
        max_size = min(len(items), MAX_GROUP)
        cached = cache.setdefault(kind, [])
        known = len(cached)
        requests = {c['request'] for c in items}
        for group in list(cached):
            if requests.issuperset(group):
                yield group
                requests.difference_update(group)
        items = [c for c in items if c['request'] in requests]
        for size in range(2, max_size + 1):
            groups, items = find_groups_of_size(items, size)
            for group in groups:
                cached.append(list({c['request'] for c in group}))
                yield cached[-1]
        for item in items:
            cached.append([item['request']])
            yield cached[-1]
        if len(cached) > known:
            save_cache(cache)     # Now and not at the end, since the search can take hours


def transaction_id(requests, changes_of):
    """The first request that gets money, or the first one"""
    if len(requests) > 1:
        for request in requests:
            if sum(change[name] for change in changes_of[request] for name in AMOUNTS) > 0:
                return request
    return requests[0]


def find_transactions(rows):
    """The key of each request, with the id of its transaction"""
    changes = [dict(row, request=request_id(row)) for row in rows]
    changes.sort(key=date_kind)

    changes_of = {}
    for change in changes:
        if not change['budget_code'].startswith(RESERVE):
            changes_of.setdefault(change['request'], []).append(change)

    for requests in find_groups(changes, load_cache()):
        requests = sorted(requests)
        in_group = [change for request in requests for change in changes_of[request]]
        assert len({date_kind(change) for change in in_group}) == 1, requests
        id = transaction_id(requests, changes_of)
        for key in {tuple(change[name] for name in KEY) for change in in_group}:
            yield dict(zip(KEY, key), transaction_id=id)


def transactions():
    return DF.Flow(
        DF.add_field('transaction_id', 'string', **{'es:keyword': True}),
        find_transactions,
        DF.select_fields(KEY + ['transaction_id']),
        DF.update_resource(-1, name='transactions'),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='national-budget-changes'),
        transactions(),
        DF.update_package(name='national-budget-changes-transactions', title='National Budget (Transactions)'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({TABLE: {'resource-name': 'transactions'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
