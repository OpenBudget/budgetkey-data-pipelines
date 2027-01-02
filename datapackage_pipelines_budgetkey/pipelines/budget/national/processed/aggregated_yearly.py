"""The budget items of each year, in all the levels of the hierarchy.

The source has a row for each item of 8 digits (takana) and phase. Here there's one row for each item, with the amounts
of all the phases, and rows for the levels above it, which are sums of the items in them: the office (2 digits), the
area (4), the program (6), the whole state (00), and the two levels of functional categories (C1, C101).
"""
import copy
import itertools
import json
from decimal import Decimal

import dataflows as DF

BUDGET = '/var/datapackages/budget/national/original/datapackage.json'
# Changes of the current year that aren't in the budget's file yet
FIXES = '/var/datapackages/budget/national/changes/current-year-fixes/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/processed/aggregated-yearly'

LAST_COMPLETED_YEAR = 2025
PROPOSAL_YEAR = None

FIELDS = {
    'year': 'שנה',
    'func_cls_code_1': 'קוד רמה 1',
    'func_cls_title_1': 'שם רמה 1',
    'func_cls_code_2': 'קוד רמה 2',
    'func_cls_title_2': 'שם רמה 2',
    'admin_cls_code_0': 'קוד סוג סעיף',
    'admin_cls_title_0': 'שם סוג סעיף',
    'admin_cls_code_2': 'קוד סעיף',
    'admin_cls_title_2': 'שם סעיף',
    'admin_cls_code_4': 'קוד תחום',
    'admin_cls_title_4': 'שם תחום',
    'admin_cls_code_6': 'קוד תכנית',
    'admin_cls_title_6': 'שם תכנית',
    'admin_cls_code_8': 'קוד תקנה',
    'admin_cls_title_8': 'שם תקנה',
    'econ_cls_code_1': 'קוד מיון רמה 1',
    'econ_cls_title_1': 'שם מיון רמה 1',
    'econ_cls_code_2': 'קוד מיון רמה 2',
    'econ_cls_title_2': 'שם מיון רמה 2',
    'direction': 'הוצאה/הכנסה',
    'non_repeating': 'פשח',
    'phase': 'סוג תקציב',
    'net': 'הוצאה נטו',
    'gross': 'הוצאה מותנית בהכנסה',
    'dedicated': 'הכנסה מיועדת',
    'commitment_allowance': 'הרשאה להתחייב',
    'personnel': 'שיא כח אדם',
    'contractors': 'עבצ',
    'amounts': 'כמות',
    'commitment_balance': 'יתרת התחיבויות',
    'covid19_expenses': 'תקציב קורונה',
}
# The amounts of money are in thousands in the source
AMOUNTS = {
    'net': 1000,
    'gross': 1000,
    'dedicated': 1000,
    'commitment_allowance': 1000,
    'personnel': 1,
    'contractors': 1,
    'amounts': 1,
    'commitment_balance': 1000,
    'covid19_expenses': 1000,
}
PHASES = {
    'מקורי': 'allocated',
    'מאושר': 'revised',
    'ביצוע': 'executed',
}
STATE = ['00', 'המדינה']

# The revised amounts of each direction and economic class have fields of their own
TOPICAL_SUMS = {
    'direction': {
        'הוצאה': 'total_direction_expense',
        'הכנסה': 'total_direction_income',
    },
    'econ_cls_title_1': {
        'הוצאות הון': 'total_econ_cls_capital_expenditure',
        'החזר חוב - קרן': 'total_econ_cls_debt_repayment_principal',
        'החזר חוב - ריבית': 'total_econ_cls_debt_repayment_interest',
        'הכנסות המדינה - בנק ישראל': 'total_econ_cls_income_bank_of_israel',
        'הכנסות המדינה - הכנסות': 'total_econ_cls_income',
        'הכנסות המדינה - מילוות': 'total_econ_cls_income_loans',
        'הכנסות המדינה - מענקים': 'total_econ_cls_income_grants',
        'הכנסות מיועדות': 'total_econ_cls_dedicated_income',
        'העברות': 'total_econ_cls_transfers',
        'העברות פנים תקציביות': 'total_econ_cls_internal_transfers',
        'השקעה': 'total_econ_cls_investment',
        'חשבונות מעבר': 'total_econ_cls_interim_accounts',
        'מתן אשראי': 'total_econ_cls_credit',
        'קניות': 'total_econ_cls_procurement',
        'רזרבות': 'total_econ_cls_reserve',
        'שכר': 'total_econ_cls_salaries',
        '*** ביצוע ללא מקביל בתקציב ***': None,    # Execution without a matching budget: has no field
    },
}

# The fields of the output, by how the rows of an item are combined
LAST = {
    'code': 'string',
    'title': 'string',
    'hierarchy': 'array',
    'parent': 'string',
    'depth': 'integer',
    'is_proposal': 'boolean',
    'budget_kind_code': 'string',
    'budget_kind_title': 'string',
    'year': 'integer',
}
# All the different values, in the order of the source, so that the first values of all these lists are of the same row
SETS = ['func_cls_title_1', 'func_cls_title_2', 'admin_cls_code_0', 'econ_cls_title_1', 'econ_cls_title_2',
        'direction', 'non_repeating']
JSONS = ['econ_cls_json', 'func_cls_json']
SUMS = ['%s_%s' % (amount, phase) for amount in AMOUNTS for phase in PHASES.values()] + \
    [field for fields in TOPICAL_SUMS.values() for field in fields.values() if field]
RESOURCE = {
    'name': 'budget',
    'path': 'data/budget.csv',
    'schema': {
        'fields': [{'name': name, 'type': type, 'format': 'default'} for name, type in LAST.items()] +
                  [{'name': name, 'type': 'array'} for name in SETS] +
                  [{'name': name, 'type': 'number'} for name in SUMS] +
                  [{'name': name, 'type': 'array'} for name in JSONS],
    },
}
CHILD_FIELDS = ['code', 'net_allocated', 'net_revised', 'title']


def amounts_of(row, phase, fix):
    """The amounts of a row, and the same amounts with the fix, in fields of the phase"""
    amounts, fixed = {}, {}
    for name, factor in AMOUNTS.items():
        value = (Decimal(0) if row[name] is None else row[name]) * factor
        field = '%s_%s' % (name, phase)
        amounts[field] = value
        fixed[field] = value + fix[name] if value and fix.get(name) else value
    for values in (amounts, fixed):
        for name, fields in TOPICAL_SUMS.items():
            field = fields[row[name].replace('  ', ' ')]
            if field:
                values[field] = values.get('net_revised', 0)
    return amounts, fixed


def level(code, title, depth, hierarchy):
    return dict(code=code, title=title, depth=depth, hierarchy=hierarchy,
                parent=hierarchy[-1][0] if hierarchy else None)


def levels_of(row):
    """The item of this row, and all the items above it that include it"""
    hierarchy = [STATE] if int(row['admin_cls_code_2']) != 0 else []
    for depth, digits in enumerate((2, 4, 6, 8), start=1):
        code = row['admin_cls_code_%d' % digits]
        if code is None:
            continue
        code = code.rjust(digits + 2, '0')
        title = row['admin_cls_title_%d' % digits] or 'לא ידוע'
        yield level(code, title, depth, hierarchy)
        hierarchy = hierarchy + [[code, title]]

    # The state's total is without the income (0000) and without the offices from 84 on, except for one economic class
    lowest = hierarchy[-1][0]
    if lowest < '0084' or row['econ_cls_code_2'] == '266':
        if lowest >= '0001':
            yield level(*STATE, 0, [])
        title = '%s' % row['func_cls_title_1']
        category = level('C%d' % int(row['func_cls_code_1']), title, -2, [STATE])
        yield dict(category, parent=None)
        yield level('%s%02d' % (category['code'], int(row['func_cls_code_2'])),
                    '%s / %s' % (title, row['func_cls_title_2']), -1, [STATE, [category['code'], title]])


def parts_of(row, phase, fix):
    """(fields, amounts) for each item that includes this row"""
    amounts, fixed = amounts_of(row, phase, fix)
    fields = dict(
        {name: row[name] for name in SETS},
        year=row['year'],
        budget_kind_code=row['admin_cls_code_0'],
        budget_kind_title=row['admin_cls_title_0'],
        is_proposal=row['year'] == PROPOSAL_YEAR,
        econ_cls_json=json.dumps([row['econ_cls_%s' % name] for name in ('code_1', 'title_1', 'code_2', 'title_2')]),
        func_cls_json=json.dumps([row['func_cls_%s' % name] for name in ('code_1', 'title_1', 'code_2', 'title_2')]),
    )
    for item in levels_of(row):
        # The fixes are of whole programs, so the items of 8 digits stay as they are
        yield dict(fields, **item), amounts if item['depth'] == 4 else fixed


def parts_in_all_phases(rows, fixes):
    for row in rows:
        phases = [PHASES[row['phase']]]
        if row['year'] > LAST_COMPLETED_YEAR:    # There's no revised budget yet, so we start from the original one
            phases.append('revised')
        for phase in phases:
            fix = {}
            if phase == 'revised':      # Only for the first row of the program
                fix = fixes.pop((row['year'], row['admin_cls_code_6'].rjust(8, '0')), {})
            yield from parts_of(row, phase, fix)


def add_part(total, fields, amounts):
    for name in LAST:
        if fields[name] is not None:
            total[name] = fields[name]
    for name in SETS + JSONS:
        if fields[name] is not None:
            total.setdefault(name, {})[fields[name]] = True     # A dictionary, as it keeps the order
    for name, value in amounts.items():
        total[name] = value + total[name] if name in total else value


def sum_items(rows, fixes):
    """One row for each item and year. Only one year is in memory at a time, so the rows of each year must be together"""
    years = set()
    for year, year_rows in itertools.groupby(rows, lambda row: row['year']):
        assert year not in years, 'The rows of %s are not together' % year
        years.add(year)
        totals = {}
        for fields, amounts in parts_in_all_phases(year_rows, fixes):
            add_part(totals.setdefault(fields['code'], {}), fields, amounts)
        for _, total in sorted(totals.items()):
            row = {name: total.get(name) for name in (*LAST, *SUMS)}
            row.update((name, list(total.get(name, []))) for name in SETS + JSONS)
            yield row


def budget_items(fixes):
    def func(package):
        package.pkg.descriptor['resources'] = [copy.deepcopy(RESOURCE)]
        yield package.pkg
        for rows in package:
            yield sum_items(rows, fixes)

    return func


def children_of(row):
    lists = [row['children-' + name] for name in CHILD_FIELDS]
    children = [dict(zip(CHILD_FIELDS, values)) for values in itertools.zip_longest(*lists)]
    for child in children:
        for name in ('net_allocated', 'net_revised'):
            child[name] = None if child[name] is None else int(child[name])
    return children


def immediate_children():
    """Another resource, with a list of the items right below each item"""
    name = 'immediate-children'
    return DF.Flow(
        DF.duplicate('budget', name, 'data/immediate-children.csv'),
        DF.join_with_self(name, ['year', 'parent'], dict(
            {'children-' + field: dict(name=field, aggregate='array') for field in CHILD_FIELDS},
            year=None,
            code=dict(name='parent'),
        )),
        DF.add_field('children', 'array', children_of, resources=name),
        DF.delete_fields(['children-' + field for field in CHILD_FIELDS], resources=name),
    )


def set_level_columns(row):
    if row.get('hierarchy'):
        for code, title in [*row['hierarchy'], (row['code'], row['title'])]:
            code = code[2:]
            if len(code) in (2, 4, 6, 8):
                row['code_level%d' % len(code)] = code
                row['title_level%d' % len(code)] = title


def add_level_columns():
    return DF.Flow(
        *[DF.add_field('%s_level%d' % (name, digits), 'string') for name in ('code', 'title') for digits in (2, 4, 6, 8)],
        set_level_columns,
    )


def aggregated_yearly(fixes):
    return DF.Flow(
        DF.concatenate({name: [source] for name, source in FIELDS.items()}, target=dict(name='budget')),
        DF.filter_rows(lambda row: row['func_cls_title_2'] != 'גרעון'),
        DF.set_type('year', type='integer'),
        DF.set_type('non_repeating', type='boolean'),
        *[DF.set_type(name, type='number') for name in AMOUNTS],
        budget_items(fixes),
        immediate_children(),
        add_level_columns(),
    )


def load_fixes():
    rows = DF.Flow(DF.load(FIXES)).results()[0][0]
    return {(row['year'], row['code']): row for row in rows}


def flow(*_):
    return DF.Flow(
        DF.load(BUDGET, resources='national-budget'),
        aggregated_yearly(load_fixes()),
        DF.update_package(
            name='processed-national-budget-aggregated-yearly',
            title='National Budget (Processed)',
            revision='2026.07.23',
        ),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(None, **{'dpp:streaming': True}),
    )
