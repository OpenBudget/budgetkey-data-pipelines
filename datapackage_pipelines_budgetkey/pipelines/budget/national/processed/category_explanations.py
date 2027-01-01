"""The explanations of the functional categories of the budget, from our two markdown files"""
import itertools
import os
import re

import dataflows as DF

FOLDER = os.path.dirname(__file__)
OUTPUT = '/var/datapackages/budget/national/processed/category-explanations'

CATEGORY = re.compile('C[0-9]+')
RESOURCE = {
    'name': 'category-explanations',
    'path': 'data/category-explanations.csv',
    'schema': {
        'fields': [
            {'name': 'budget_code', 'type': 'string'},
            {'name': 'explanation', 'type': 'string'},
            {'name': 'explanation_short', 'type': 'string'},
            {'name': 'source', 'type': 'string'},
        ]
    }
}


def close(cats, rows, source, property):
    rows = ''.join(rows)
    for cat in cats:
        yield {
            'budget_code': cat,
            property: rows,
            'source': source
        }


def parse(lines, property):
    """A row for each category in each heading (### C1 C2 ...), with the text below it as HTML, in the field `property`"""
    cats = None
    rows = []
    source = None

    for line in lines:

        line = line.strip()
        if not line:
            continue

        if line.startswith('### '):
            if cats:
                yield from close(cats, rows, source, property)
            cats = CATEGORY.findall(line)
            rows = []
            source = 'צוות מפתח התקציב'
        elif line.startswith('#### '):
            source = line[5:]
        elif line.startswith('- ') or line.startswith('* '):
            rows.append('<li>{}</li>'.format(line[2:]))
        else:
            rows.append('<p>{}</p>'.format(line))

    yield from close(cats, rows, source, property)


def parse_file(filename, property):
    with open(os.path.join(FOLDER, filename)) as lines:
        yield from parse(lines, property)


def flow(*_):
    rows = itertools.chain(
        parse_file('category-explanations.md', 'explanation'),
        parse_file('category-explanations-short.md', 'explanation_short'),
    )
    return DF.Flow(
        DF.load((dict(resources=[RESOURCE]), [rows])),
        DF.update_package(name='category-explanations'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
