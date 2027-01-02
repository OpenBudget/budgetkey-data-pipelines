"""The items of the budget in each year, each with the list of the items right below it"""
import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = '/var/datapackages/budget/national/processed/aggregated-yearly/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/processed/with-extras'


def add_children():
    return DF.Flow(
        DF.join('immediate-children', ['year', 'code'], 'budget', ['year', 'code'], dict(children=None)),
        DF.sort_rows('{year}{code}', resources='budget'),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='immediate-children'),
        DF.load(INPUT, resources='budget'),
        add_children(),
        DF.update_package(
            name='processed-national-budget-with-extras',
            title='תקציב מדינת ישראל, 1997-2026',
            readme='התקציב השנתי של ממשלת ישראל, כפי שמפורסם על ידי אגף התקציבים - ועוד קצת עיבודים שלנו.',
        ),
        DF.dump_to_path(OUTPUT),
        DF.set_primary_key(['code', 'year'], resources='budget'),
        dump_to_sql_atomic({'raw_budget': {'resource-name': 'budget'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
