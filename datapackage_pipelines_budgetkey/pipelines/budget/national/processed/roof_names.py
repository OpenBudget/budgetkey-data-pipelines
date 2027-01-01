"""The names of the main items of the budget (the offices, such as 0020), and of the functional categories with three
digits (such as C111), for each year"""
import dataflows as DF

INPUT = '/var/datapackages/budget/national/processed/with-extras/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/processed/roof-names'


def is_roof(row):
    return bool(row['code']) and len(row['code']) == 4


def roof_names():
    return DF.Flow(
        DF.filter_rows(is_roof),
        DF.concatenate(dict(year=[], code=[], title=[]), target=dict(name='concat')),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='budget'),
        roof_names(),
        DF.update_package(name='national-budget-roof-names', title='National Budget Main Item Names'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
