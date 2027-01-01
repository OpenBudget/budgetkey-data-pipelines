"""All the reports together, for the search index: what's special in each report is inside `details`"""
import dataflows as DF

DISTRICTS = '/var/datapackages/reports/ngo-districts/datapackage.json'
ACTIVITIES = '/var/datapackages/reports/ngo-activity/datapackage.json'
OUTPUT = '/var/datapackages/reports/all'

COMMON = ['key', 'kind', 'title']


def describe_details(package):
    """`details` is one object, so its fields are described in the package"""
    for resource in package.pkg.descriptor['resources']:
        package.pkg.descriptor['collated-schema:%s:details' % resource['name']] = dict(
            fields=[field for field in resource['schema']['fields'] if field['name'] not in COMMON])
    yield package.pkg
    yield from package


def details(row):
    return {name: row[name] for name in sorted(row) if name not in COMMON}


def score(row):
    """Reports on more associations come first"""
    total = row['details']['report']['total']
    return 10 + (total.get('total_amount') or total['count'])


def all_reports():
    return DF.Flow(
        describe_details,
        DF.add_field('details', 'object', details, **{'es:schema': {}, 'es:index': False}),
        DF.concatenate(dict(key=[], kind=[], title=[], details=[]), target=dict(name='reports')),
        DF.set_type('title', **{'es:title': True}),
        DF.set_type('kind', type='string', **{'es:keyword': True}),
        DF.set_type('key', type='string', **{'es:keyword': True}),
        DF.set_primary_key(['key']),
        DF.add_field('score', 'number', score, **{'es:score-column': True}),
    )


def flow(*_):
    return DF.Flow(
        DF.load(DISTRICTS),
        DF.load(ACTIVITIES),
        all_reports(),
        DF.update_package(name='all-reports'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
