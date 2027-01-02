"""All the supports: joins the yearly files of the scraper, and gives the fields the same names in all the years"""
import dataflows as DF

INPUT = '/var/datapackages/supports/yearly-{year}/datapackage.json'
OUTPUT = '/var/datapackages/supports/all'
YEARS = range(2004, 2027)       # As in supports-old and supports-latest, in pipeline-spec.yaml

FIELDS = dict(
    support_title=['ZZTXT40', 'תקנה (ZZTXT40)'],
    recipient=['מגיש'],
    recipient_entity_id=['מספר מזהה'],
    supporting_ministry=['משרד'],
    amount_total=['סה"כ'],
    request_type=['סוג בקשה'],
    amount_approved=['סכום מאושר'],
    amount_advance=['סכום מקדמות'],
    amount_paid=['סכום תשלום'],
    year_requested=['שנת בקשה'],
    year_paid=['שנת תשלום'],
    budget_code=['תקנה - מפתח', 'תקנה (ZCMMT_ITM) - מפתח'],
)
UNKNOWN_CODE = '99999999'
NOT_ALLOCATED = 'אינו מוקצה'


def fix_values(row):
    code = row['budget_code']
    row['budget_code'] = '00' + (code if len(code) == 8 else UNKNOWN_CODE)
    if row['year_paid'] == NOT_ALLOCATED:
        row['year_paid'] = None
    row['support_title'] = ' '.join(row['support_title'].split())


def same_fields():
    return DF.Flow(
        DF.concatenate(FIELDS, target=dict(name='supports')),
        fix_values,
        DF.set_type('amount.+', type='number'),
        DF.set_type('year.+', type='integer'),
        DF.set_type('request_type', **{'es:keyword': True}),
        DF.set_type('budget_code', **{'es:keyword': True, 'constraints': {'required': True, 'minLength': 10}}),
    )


def flow(*_):
    return DF.Flow(
        *[DF.load(INPUT.format(year=year)) for year in YEARS],
        same_fields(),
        DF.update_package(name='all-supports', title='כלל נתוני התמיכות מאתר התמיכות הממשלתי', revision='2026-01-1'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
