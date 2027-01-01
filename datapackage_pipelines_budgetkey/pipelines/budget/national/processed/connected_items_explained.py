"""The connected budget items, with the explanations of the functional categories (C1, C111...)"""
import dataflows as DF

EXPLANATIONS = '/var/datapackages/budget/national/processed/category-explanations/datapackage.json'
BUDGET = '/var/datapackages/budget/national/processed/connected-items/datapackage.json'
OUTPUT = '/var/datapackages/budget/national/processed/connected-items-explained'


def add_explanations():
    return DF.Flow(
        DF.join('category-explanations', ['budget_code'], 'budget', ['code'], dict(
            explanation=None,
            explanation_short=None,
            explanation_source=dict(name='source'),
        )),
        DF.set_type('explanation_source', resources='budget', **{'es:index': False}),
    )


def flow(*_):
    return DF.Flow(
        DF.load(EXPLANATIONS, resources='category-explanations'),
        DF.load(BUDGET, resources='budget'),
        add_explanations(),
        DF.update_package(
            name='connected-items-explained',
            title='National Budget (Joined with category-explanations)',
            revision='2025.03.04',
        ),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
