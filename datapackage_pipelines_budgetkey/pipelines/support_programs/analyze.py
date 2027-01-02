"""The support programs: one row for each program_key, with its years, names, budget codes, recipients and amounts"""
from itertools import groupby

import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = '/var/datapackages/supports/with-entities/datapackage.json'
OUTPUT = '/var/datapackages/support-programs/all'

NOT_INDEXED = {'es:index': False, 'es:itemType': 'object'}
TEXTS = {'es:itemType': 'string'}


def total(rows, field):
    return sum(float(row[field] or 0) for row in rows)


def ratio(part, whole, default=None):
    return part / whole if whole else default


def average(values):
    values = [value for value in values if value is not None]
    return ratio(sum(values), len(values))


def group(rows, get_key):
    groups = {}
    for row in rows:
        groups.setdefault(get_key(row), []).append(row)
    return groups


def get_year(row):
    return row['year_requested']


def get_kind(row):
    return row['entity_kind'] or 'other'


def amounts(rows):
    """What was approved and paid, in total and in each year"""
    per_year = {}
    for year, year_rows in group(rows, get_year).items():
        approved, paid = total(year_rows, 'amount_approved'), total(year_rows, 'amount_paid')
        per_year[year] = dict(approved=approved, paid=paid, utilization=ratio(paid, approved))
    return dict(
        total_approved=total(rows, 'amount_approved'),
        total_paid=total(rows, 'amount_paid'),
        per_year=per_year,
        average_utilization=average(year['utilization'] for year in per_year.values()),
    )


def names_by_year(rows, field):
    """The names that the program had: [first year, last year, name], and the latest is the last one"""
    names = [[min(map(get_year, name_rows)), max(map(get_year, name_rows)), name]
             for name, name_rows in group(rows, lambda row: row[field]).items()]
    return sorted(names, key=lambda name: name[1])


def get_recipients(rows):
    entities = group([row for row in rows if row['entity_id']], lambda row: row['entity_id'])
    recipients = [dict(id=entity_id, name=entity_rows[0]['entity_name'], kind=get_kind(entity_rows[0]),
                       **amounts(entity_rows))
                  for entity_id, entity_rows in entities.items()]
    return sorted(recipients, key=lambda entity: entity['total_paid'] or -1, reverse=True)


def get_entity_kinds(rows):
    kinds = [dict(kind=kind, count=len(kind_rows), **amounts(kind_rows))
             for kind, kind_rows in group(rows, get_kind).items()]
    total_approved, total_paid = (sum(kind[field] for kind in kinds) for field in ('total_approved', 'total_paid'))
    for kind in kinds:
        kind['pct'] = kind['count'] / len(rows)
        kind['pct_approved'] = ratio(kind['total_approved'], total_approved, 0)
        kind['pct_paid'] = ratio(kind['total_paid'], total_paid, 0)
    return kinds


def get_years(rows, recipients):
    """The amounts of each year. The utilization is the average of the recipients, and not that of the sums"""
    return {year: dict(approved=sums['approved'], paid=sums['paid'], average_utilization=average(
                recipient['per_year'][year]['utilization'] for recipient in recipients if year in recipient['per_year']))
            for year, sums in amounts(rows)['per_year'].items()}


def analyze_program(program_key, rows):
    titles = names_by_year(rows, 'support_title')
    ministries = names_by_year([row for row in rows if row['supporting_ministry']], 'supporting_ministry')
    # Lists and not tuples, which dump_to_sql doesn't accept inside an array
    budget_codes = sorted({(code['year'], code['code'], code['title'], code['doc_id'])
                           for row in rows for code in row['resolved_budget_codes']}, key=lambda code: code[0])
    request_types = sorted({(row['year_requested'], row['request_type']) for row in rows}, key=lambda x: x[0])
    recipients = get_recipients(rows)
    kinds = get_entity_kinds(rows)
    min_year, max_year = min(map(get_year, rows)), max(map(get_year, rows))
    return dict(
        program_key=program_key,
        title=titles[-1][2],
        all_titles=titles,
        budget_codes=[list(code) for code in budget_codes],
        supporting_ministry=ministries[-1][2] if ministries else None,
        request_type=request_types[-1][1],
        all_supporting_ministries=ministries,
        total_entities=len(recipients),
        total_entity_kinds=len(kinds),
        entity_kinds=kinds,
        total_approved=sum(kind['total_approved'] for kind in kinds),
        total_paid=sum(kind['total_paid'] for kind in kinds),
        average_utilization=average(recipient['average_utilization'] for recipient in recipients),
        per_year=get_years(rows, recipients),
        min_year=min_year,
        max_year=max_year,
        year_range=f'{min_year}-{max_year}' if min_year < max_year else str(min_year),
        year_span=max_year - min_year + 1,
        recipients=recipients,
    )


def score(row):
    return 1 + row['total_approved'] / 1000 / (row['year_span'] ** 0.5)


def analyze_programs(rows):
    for program_key, program_rows in groupby(rows, lambda row: row['program_key']):
        yield analyze_program(program_key, list(program_rows))


def analyze():
    return DF.Flow(
        DF.filter_rows(lambda row: row['program_key'] is not None),
        DF.sort_rows('{program_key}'),
        DF.add_field('title', 'string', **{'es:title': True}),
        DF.add_field('total_entities', 'integer'),
        DF.add_field('total_entity_kinds', 'integer'),
        DF.add_field('total_approved', 'number'),
        DF.add_field('total_paid', 'number'),
        DF.add_field('average_utilization', 'number'),
        DF.add_field('per_year', 'object', **{'es:index': False}),
        DF.add_field('min_year', 'integer'),
        DF.add_field('max_year', 'integer'),
        DF.add_field('year_range', 'string'),
        DF.add_field('year_span', 'integer'),
        DF.add_field('all_titles', 'array', **TEXTS),
        DF.add_field('all_supporting_ministries', 'array', **TEXTS),
        DF.add_field('budget_codes', 'array', **NOT_INDEXED),
        DF.add_field('entity_kinds', 'array', **NOT_INDEXED),
        DF.add_field('recipients', 'array', **NOT_INDEXED),
        analyze_programs,
        DF.select_fields([
            'program_key',
            'title',
            'supporting_ministry',
            'request_type',
            'total_entities',
            'total_entity_kinds',
            'total_approved',
            'total_paid',
            'average_utilization',
            'per_year',
            'min_year',
            'max_year',
            'year_range',
            'year_span',
            'all_titles',
            'all_supporting_ministries',
            'budget_codes',
            'entity_kinds',
            'recipients',
        ]),
        DF.set_type('supporting_ministry', **{'es:keyword': True}),
        DF.set_type('request_type', **{'es:keyword': True}),
        DF.add_field('score', 'number', score),
        DF.update_resource(-1, name='support_programs'),
        DF.set_primary_key(['program_key']),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='supports'),
        analyze(),
        DF.update_package(name='all-support-programs', title='All support programs with analyzed data',
                          revision='2025-29-07-01'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic(dict(
            support_programs={'resource-name': 'support_programs', 'indexes_fields': [['program_key']]},
        ), engine='env://DPP_DB_ENGINE'),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
