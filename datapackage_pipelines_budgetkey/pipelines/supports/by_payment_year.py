"""Supports, with one row for each budget code, recipient, request type and year of payment"""
import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = '/var/datapackages/supports/with-entities/datapackage.json'
OUTPUT = '/var/datapackages/supports/by-payment-year'

KEY = ['budget_code', 'year_paid', 'recipient', 'request_type']


def totals():
    return DF.Flow(
        DF.join_with_self('supports', KEY, dict(
            budget_code=None,
            year_paid=None,
            recipient=None,
            entity_id=None,
            entity_name=None,
            entity_kind=None,
            request_type=None,
            support_title=dict(aggregate='max'),
            supporting_ministry=dict(aggregate='set'),
            amount_total=dict(aggregate='sum'),
            amount_approved=dict(aggregate='sum'),
            amount_advance=dict(aggregate='sum'),
            amount_paid=dict(aggregate='sum'),
            years_requested=dict(name='year_requested', aggregate='set'),
            recipient_entity_id=dict(aggregate='max'),
        )),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='supports'),
        totals(),
        DF.update_package(name='all-supports', title='All support data, aggregated by payment year'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic(dict(
            supports_by_payment_year={'resource-name': 'supports', 'indexes_fields': [['budget_code']]},
        ), engine='env://DPP_DB_ENGINE'),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
