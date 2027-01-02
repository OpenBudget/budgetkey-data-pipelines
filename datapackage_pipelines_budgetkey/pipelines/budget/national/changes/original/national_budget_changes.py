"""All the changes of the national budget since 2005, approved and pending, from the yearly files of gov.il"""
import datetime
import logging
from decimal import Decimal

import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.current_year_urls import get_current_year_urls
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.past_years import with_past_years
from datapackage_pipelines_budgetkey.processors.resource_without_excel_formulas_lib import (
    download, iter_content_without_excel_formulas)

PAST_YEARS = 'https://budgetkey-files.ams3.digitaloceanspaces.com/yearly-budgets/BudgetChanges_past_approv_data_'
OUTPUT = '/var/datapackages/budget/national/changes/original'
TABLE = 'raw_budget_changes'

FIRST_YEARS = ['2005.xlsx', '2006.xlsx', '2007.xlsx', '2008.xlsx', '2009.xlsx', '2010.xlsx', '2011.csv', '2012.xlsx',
               '2013.xlsx']

# The files since 2014 are as in gov.il, with the headers in this row. There's no need to add years here: the current
# year, and the years since 2026 that gov.il doesn't have any more, are found in each run (see past_years.py)
HEADER_ROWS = {2014: 2, 2015: 2, 2016: 2, 2017: 3, 2018: 3, 2019: 4, 2020: 4, 2021: 4, 2022: 4, 2023: 4, 2024: 4,
               2025: 4}
CURRENT_HEADER_ROW = 4

APPROVED, PENDING = 'approv_data', 'vaada_data'     # The keys of current_year_urls
PENDING_RESOURCE = 'pending_changes_current'

FIELDS = {
    'year': ['שנה', ' שנה'],
    'leading_item': ['סעיף מוביל', 'מספר הסעיף', 'סעיף'],
    'req_code': ['מספר בקשה'],
    'req_title': ['תיאור בקשה'],
    'change_code': ['קוד שינוי'],
    'change_title': ['שם שינוי'],
    'change_type_id': ['קוד סוג בקשה'],
    'change_type_name': ['שם סוג בקשה'],
    'committee_id': ['מספר וועדה'],
    'budget_code': ['קוד תוכנית', 'מספר תוכנית'],
    'budget_title': ['שם תוכנית'],
    'net_expense_diff': ['הוצאות נטו', 'סכום השינוי: הוצאות נטו'],
    'gross_expense_diff': ['הוצאה מותנית בהכנסה', 'סכום השינוי: הוצאה מותנית'],
    'allocated_income_diff': ['הכנסה מיועדת', 'סכום השינוי: הכנסה מיועדת'],
    'commitment_limit_diff': ['הרשאה להתחייב', 'סכום השינוי: הרשאה להתחייב'],
    'personnel_max_diff': ['שיא כא', 'סכום השינוי: שיא כח אדם'],
    'date': ['תאריך אישור', 'תאריך משלוח לוועדה'],
    'pending': [],
}
AMOUNTS = ['net_expense_diff', 'gross_expense_diff', 'allocated_income_diff', 'commitment_limit_diff']
REQUIRED = dict(constraints=dict(required=True))
NUMBER = dict(type='number', groupChar=',')
TYPES = {
    'budget_code': dict(type='string', **REQUIRED),
    'year': dict(type='integer', **REQUIRED),
    **{name: dict(type='integer') for name in ('leading_item', 'req_code', 'change_code', 'change_type_id',
                                               'committee_id')},
    **{name: NUMBER for name in AMOUNTS + ['personnel_max_diff']},
    'date': dict(type='date'),
}
DATE_FORMATS = ['%d/%m/%Y', '%Y-%m-%dT%H:%M:%S', '%m/%d/%y']


def parse_date(text):
    """A date, or None when it's empty. A text in an unknown format stays as it is, and fails later as not a date"""
    if text is None or not text.strip():
        return None
    for date_format in DATE_FORMATS:
        try:
            return datetime.datetime.strptime(text, date_format).date()
        except ValueError:
            continue
    return text


def in_shekels(amount):
    """The amounts in the files are in thousands"""
    if isinstance(amount, str):
        return amount.replace(',', '') + '000'
    if isinstance(amount, (float, Decimal)):
        return amount * 1000
    logging.warning('Invalid amount: %r', amount)
    return 0


def fix_values(rows):
    """Leaves out rows without a budget code, such as totals"""
    for row in rows:
        code = (row['budget_code'] or '').strip()
        if code:
            row['budget_code'] = code.rjust(8, '0')
            row['date'] = parse_date(row['date'])
            for name in AMOUNTS:
                row[name] = in_shekels(row[name])
            yield row


def one_table():
    return DF.Flow(
        DF.concatenate(FIELDS, dict(name='national-budget-changes')),
        fix_values,
        *[DF.set_type(name, **options) for name, options in TYPES.items()],
    )


def csv_resource(name, content, header_row):
    headers, rows = iter_content_without_excel_formulas(
        content, dict(tabulator=dict(encoding='windows-1255', headers=header_row)))
    resource = dict(name=name, path='data/%s.csv' % name,
                    schema=dict(fields=[dict(name=header, type='string') for header in headers]))
    return DF.load((dict(resources=[resource]), [rows]))


def flow(*_):
    urls = get_current_year_urls()
    return DF.Flow(
        *[DF.load(PAST_YEARS + file, name='f' + file[:4], infer_strategy='strings', cast_strategy='strings')
          for file in FIRST_YEARS],
        *[csv_resource('changes_%d' % year, download('%s%d.csv' % (PAST_YEARS, year)), header_row)
          for year, header_row in HEADER_ROWS.items()],
        *[csv_resource('changes_%d' % year, content, CURRENT_HEADER_ROW)
          for year, content in with_past_years(APPROVED, download(urls[APPROVED]))],
        DF.add_field('pending', 'boolean', False),
        csv_resource(PENDING_RESOURCE, download(urls[PENDING]), CURRENT_HEADER_ROW),
        DF.add_field('pending', 'boolean', True, resources=PENDING_RESOURCE),
        one_table(),
        DF.update_package(name='national-budget-changes', title='National Budget Amendments', revision='2026-08-02'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({TABLE: {'resource-name': 'national-budget-changes'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
