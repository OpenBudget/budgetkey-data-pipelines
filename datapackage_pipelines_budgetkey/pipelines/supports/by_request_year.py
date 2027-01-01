"""Supports, with one row for each program, budget code, recipient, title and year of request, and all its payments.
The supports in the search and in the site are made of this"""
from decimal import Decimal

import dataflows as DF
from slugify import slugify

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = '/var/datapackages/supports/with-entities/datapackage.json'
OUTPUT = '/var/datapackages/supports/by-request-year'

KEY = ['program_key', 'budget_code', 'year_requested', 'recipient_key', 'support_title']
PRIMARY_KEY = ['budget_code', 'year_requested', 'recipient_key', 'support_title']
PAYMENT_FIELDS = ['amount_advance', 'amount_approved', 'amount_paid', 'amount_total', 'recipient_entity_id',
                  'resolved_budget_codes', 'support_title', 'supporting_ministry', 'year_paid']


def payment(row):
    values = ((name, row[name]) for name in PAYMENT_FIELDS)
    return {name: float(value) if isinstance(value, Decimal) else value for name, value in values}


def short_id(row):
    return (row['entity_id'] or slugify(row['recipient'], max_length=32)).strip()


def score(row):
    return max(1, (row['amount_approved'] or 0) / 1000)


def totals():
    return DF.Flow(
        DF.add_field('payments', 'object', payment),
        DF.add_field('recipient_key', 'string', lambda row: row['recipient_entity_id']),
        DF.join_with_self('supports', KEY, dict(
            program_key=None,
            budget_code=None,
            year_requested=None,
            recipient_key=None,
            recipient=None,
            support_title=None,
            request_type=None,
            entity_name=None,
            entity_id=None,
            entity_kind=None,
            supporting_ministry=dict(aggregate='last'),
            recipient_entity_id=None,
            amount_approved=dict(aggregate='max'),
            amount_paid=dict(aggregate='sum'),
            amount_total=dict(aggregate='sum'),
            resolved_budget_codes=None,
            last_payment_year=dict(name='year_paid', aggregate='max'),
            last_payment_amount=dict(name='amount_paid', aggregate='last'),
            payments=dict(aggregate='array'),
        )),
        DF.add_field('short_id', 'string', short_id, **{'es:index': False}),
        DF.add_field('score', 'number', score, **{'es:score-column': True}),
        DF.set_type('support_title', **{'es:title': True}),
        DF.set_type('payments', **{'es:itemType': 'object', 'es:index': False}),
        DF.set_primary_key(PRIMARY_KEY),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='supports'),
        totals(),
        DF.update_package(name='all-supports', title='All support data, aggregated by request year'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic(dict(
            supports_by_request_year={'resource-name': 'supports'},
        ), engine='env://DPP_DB_ENGINE'),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
