"""The state's budget books since 1997, as the Ministry of Finance publishes them: a file for each year, with a row for
each item (takana) and phase (original, approved, executed)"""
import dataflows as DF

SOURCE = 'https://budgetkey-files.ams3.digitaloceanspaces.com/yearly-budgets/'
FILES = {year: 'tableau_BudgetData%d.xlsx' % year for year in range(1997, 2027)}
FILES[2018] = 'BudgetData2018.xlsx'
FILES[2019] = 'tableau_BudgetData2019-1.xlsx'

OUTPUT = '/var/datapackages/budget/national/original'

FIELDS = [
    'שנה',
    'קוד רמה 1', 'שם רמה 1', 'קוד ושם רמה 1',
    'קוד רמה 2', 'שם רמה 2', 'קוד ושם רמה 2',
    'קוד סוג סעיף', 'שם סוג סעיף',
    'קוד סעיף', 'שם סעיף', 'קוד ושם סעיף',
    'קוד תחום', 'שם תחום', 'קוד ושם תחום',
    'קוד תכנית', 'שם תכנית', 'קוד ושם תכנית',
    'קוד תקנה', 'שם תקנה', 'קוד ושם תקנה',
    'קוד מיון רמה 1', 'שם מיון רמה 1', 'קוד ושם מיון רמה 1',
    'קוד מיון רמה 2', 'שם מיון רמה 2', 'קוד ושם מיון רמה 2',
    'הוצאה/הכנסה', 'פשח', 'סוג תקציב',
    'הוצאה נטו', 'הוצאה מותנית בהכנסה', 'הכנסה מיועדת', 'הרשאה להתחייב', 'שיא כח אדם', 'עבצ', 'כמות',
    'יתרת התחיבויות', 'תקציב קורונה',
]


def has_year_and_phase(row):
    return bool(row.get('שנה') and row.get('סוג תקציב'))


def one_table():
    """All the years in one resource, with the same fields. A field that a year's file doesn't have is empty"""
    return DF.Flow(
        DF.filter_rows(has_year_and_phase),
        DF.concatenate({field: [] for field in FIELDS}, target=dict(name='national-budget')),
        DF.set_type('עבצ', type='number'),
        DF.set_type('כמות', type='number'),
        DF.filter_rows(lambda row: row['קוד מיון רמה 1'] != 'ZZZ'),
    )


def flow(*_):
    return DF.Flow(
        *[DF.load(SOURCE + file, name='budget%d' % year, sheet=1, force_strings=True)
          for year, file in FILES.items()],
        one_table(),
        DF.update_package(name='national-budget', title='National Budget', revision='2026-06-30'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
