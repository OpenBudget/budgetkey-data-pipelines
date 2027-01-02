"""The changes of the national budget, with a row for each transaction: its changes, explanation, score and summary.
Also writes a row for each single change, with the AI's explanation of it."""
import datetime
from decimal import Decimal

import dataflows as DF
import datapackage

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.processed.ai_describe_changes import explain
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.processed.unwind_individual_changes import unwind

EXPLANATIONS = '/var/datapackages/budget/national/changes/explanations/datapackage.json'
TRANSACTIONS = '/var/datapackages/budget/national/changes/transactions/datapackage.json'
CHANGES = '/var/datapackages/budget/national/changes/original/datapackage.json'
ROOF_NAMES = 'https://next.obudget.org/datapackages/budget/national/processed/roof-names/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/changes/full'
OUTPUT_ENRICHED = '/var/datapackages/budget/national/changes/raw-budget-changes-enriched'
TABLE = 'budget_changes'
TABLE_ENRICHED = 'raw_budget_changes_enriched'

RESOURCE = 'national-budget-changes'
REQUEST = ['year', 'leading_item', 'req_code']
AMOUNTS = ['net_expense_diff', 'gross_expense_diff', 'allocated_income_diff', 'commitment_limit_diff']
PERSONNEL = 'personnel_max_diff'

STRING, INTEGER, KEYWORD = {'es:itemType': 'string'}, {'es:itemType': 'integer'}, {'es:keyword': True}
HEBREW = {'es:hebrew': True}
ATTRIBUTES = {
    'req_title': {**STRING, 'es:title': True},
    'change_code': INTEGER,
    'change_title': STRING,
    'change_type_id': INTEGER,
    'change_type_name': {**STRING, **KEYWORD},
    'committee_id': INTEGER,
    'budget_code_title': {**STRING, **KEYWORD},
    'change_list': {'es:itemType': 'object', 'es:schema': {'fields': [
        dict(name='budget_code_title', type='string', **KEYWORD),
        dict(name='change_id', type='string', **KEYWORD),
        *[dict(name=name, type='number') for name in AMOUNTS + [PERSONNEL]],
        dict(name='ai_change_explanation', type='string', **HEBREW),
        dict(name='ai_budget_item_description', type='string', **HEBREW),
    ]}},
    'date': {'es:itemType': 'date'},
    'pending': {'es:itemType': 'boolean'},
    'explanation': {**STRING, **HEBREW},
}


def is_reserve_of_other_office(row):
    """The general reserve (47) has changes of its own, and also the other side of the other offices' changes"""
    return row['budget_code'].startswith('0047') and row['leading_item'] != 47


def change_details(row):
    # In alphabetical order, since it's also the order in the AI's prompt. With another order the saved answers aren't
    # found, and it's asked (and paid) again
    return dict(
        allocated_income_diff=row['allocated_income_diff'],
        budget_code_title=row['budget_code_title'],
        change_id='%02d-%03d' % (row['leading_item'], row['req_code']),
        commitment_limit_diff=row['commitment_limit_diff'],
        gross_expense_diff=row['gross_expense_diff'],
        net_expense_diff=row['net_expense_diff'],
        personnel_max_diff=row['personnel_max_diff'],
    )


def score(row, next_year):
    """In thousands of NIS, and half of that for each year that passed"""
    amounts = [row[name] for name in AMOUNTS]
    total = sum(abs((amount or 0) / Decimal(1000)) for amount in amounts)
    total += abs((row[PERSONNEL] or 0) / Decimal(0.1))     # One person year counts as 10K NIS
    return max(1, total / 2 ** abs(next_year - row['year']))


def summary(row, roof_names):
    """What the transaction does to each office: a list of [code, amount, name], from the largest amount"""
    roofs = {}
    for change in row['change_list']:
        code = change['budget_code_title'][:4]
        roofs[code] = roofs.get(code, 0) + sum(change[name] for name in AMOUNTS)
    roofs = [[code, amount, roof_names.get((row['year'], code), code)]
             for code, amount in sorted(roofs.items(), key=lambda roof: -abs(roof[1]))]
    return {
        'from': [roof for roof in roofs if roof[1] <= 0],
        'kind': row['change_title'][0],
        'title': row['req_title'][0],
        'to': [roof for roof in roofs if roof[1] >= 0],
    }


def load_roof_names():
    rows = datapackage.Package(ROOF_NAMES).resources[0].iter(keyed=True)
    return {(row['year'], row['code']): row['title'] for row in rows}


def group_by_transaction():
    return DF.Flow(
        DF.filter_rows(lambda row: not is_reserve_of_other_office(row), resources=RESOURCE),
        DF.add_field('budget_code_title', 'string', '{budget_code}:{budget_title}'.format_map, resources=RESOURCE),
        DF.join('transactions', REQUEST, RESOURCE, REQUEST, dict(transaction_id=None)),
        DF.filter_rows(lambda row: row['transaction_id'] is not None, resources=RESOURCE),
        DF.set_type('transaction_id', resources=RESOURCE, constraints=dict(required=True)),
        DF.add_computed_field(operation='sum', target='amount', source=AMOUNTS, resources=RESOURCE),
        DF.add_field('change_list', 'object', change_details, resources=RESOURCE),
        DF.join_with_self(RESOURCE, ['transaction_id'], dict(
            **dict.fromkeys(REQUEST + ['transaction_id']),
            **{name: dict(aggregate='set') for name in (
                'req_title', 'change_code', 'change_title', 'change_type_id', 'change_type_name', 'committee_id',
                'budget_code_title', 'date', 'pending')},
            **{name: dict(aggregate='sum') for name in AMOUNTS + [PERSONNEL, 'amount']},
            change_list=dict(aggregate='array'),
            is_pending=dict(name='pending', aggregate='max'),
        )),
        DF.join('explanations', REQUEST, RESOURCE, REQUEST, dict(explanation=None)),
    )


def add_details(roof_names, next_year):
    return DF.Flow(
        DF.add_field('score', 'number', lambda row: score(row, next_year), **{'es:score-column': True}),
        DF.add_field('summary', 'object', lambda row: summary(row, roof_names), **{'es:index': False}),
        explain(),
        *[DF.set_type(name, **attributes) for name, attributes in ATTRIBUTES.items()],
        DF.set_primary_key(['transaction_id']),
    )


def strip_texts(row):
    """Some of the AI's texts end with a space. The table has them without it, and the file as they are"""
    for name, value in row.items():
        if isinstance(value, str):
            row[name] = value.strip()


def flow(*_):
    return DF.Flow(
        DF.load(EXPLANATIONS, resources='explanations'),
        DF.load(TRANSACTIONS, resources='transactions'),
        DF.load(CHANGES, resources=RESOURCE),
        group_by_transaction(),
        add_details(load_roof_names(), datetime.date.today().year + 1),
        DF.update_package(name='national-budget-changes-full'),
        # The table has to be first: it turns the amounts in change_list into floats, and the file fails on Decimals
        dump_to_sql_atomic({TABLE: {'resource-name': RESOURCE}}),
        DF.dump_to_path(OUTPUT),
        unwind(),
        DF.set_primary_key(None),
        DF.dump_to_path(OUTPUT_ENRICHED),
        strip_texts,
        dump_to_sql_atomic({TABLE_ENRICHED: {'resource-name': RESOURCE}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
