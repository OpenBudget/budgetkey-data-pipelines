"""The total of the whole budget (the item 00), for each year"""
import dataflows as DF

INPUT = '/var/datapackages/budget/national/processed/with-extras/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/processed/totals'


def only_the_total():
    return DF.filter_rows(lambda row: row['code'] == '00')


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='budget'),
        only_the_total(),
        DF.update_package(name='national-budget-totals', title='National Budget Totals'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
