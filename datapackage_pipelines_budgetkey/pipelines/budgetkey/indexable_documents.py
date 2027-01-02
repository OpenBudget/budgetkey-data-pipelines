"""Documents for the website, each with a key and a list of rows. The only one now is the budget by function"""
import dataflows as DF

INPUT = '/var/datapackages/budgetkey/budget-functional-aggregates/datapackage.json'
OUTPUT = '/var/datapackages/budgetkey/documents'


def collate(package):
    """One row for each resource: its name, and all its rows"""
    names = [resource['name'] for resource in package.pkg.descriptor['resources']]
    package.pkg.descriptor['resources'] = [dict(
        name='document',
        path='data/documents.csv',
        schema=dict(
            fields=[
                {'name': 'key', 'type': 'string'},
                {'name': 'value', 'type': 'array', 'es:itemType': 'object', 'es:index': False},
            ],
            primaryKey=['key'],
        ),
    )]
    yield package.pkg
    yield (dict(key=name, value=[dict(row) for row in rows]) for name, rows in zip(names, package))


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='budget-functional-aggregates'),
        collate,
        DF.update_package(
            name='indexable-documents',
            title='Indexable Documents',
            description='Indexable documents with key and value (to be used in the website)',
        ),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
