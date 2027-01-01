"""What the two reports on associations share: whom they count, and the shape of their output.

A report has one row for each group of active associations: those of a field of activity, or of a district.
In that row, `report` has the numbers of each subset of the group: {'total': {...}, 'proper_management': {...}, ...}.
A subset that has no associations in the group isn't there.
"""
from collections import Counter

import dataflows as DF

APPROVED = 'יש אישור'
SUBSETS = {
    'has_article_46': lambda row: row['association_has_article_46'] == APPROVED,
    'is_new_org': lambda row: row['association_is_new_org'],
    'proper_management': lambda row: row['association_proper_management'] == APPROVED,
    'total': lambda row: True,
}


def groups_of_active(rows, groups_of_row):
    """(group, its active associations), sorted by the group. An association can be in several groups."""
    groups = {}
    for row in rows:
        if row['association_status_active']:
            for group in groups_of_row(row):
                groups.setdefault(group, []).append(row)
    return sorted(groups.items(), key=lambda item: str(item[0]))


def by_subset(associations, subsets, summary):
    members = {subset: [row for row in associations if SUBSETS[subset](row)] for subset in subsets}
    return {subset: summary(subset, rows) for subset, rows in members.items() if rows}


def most_common(values):
    """[(value, how many times)], from the most common one. Equal ones stay in the order they first appeared in."""
    return Counter(value for value in values if value is not None).most_common()


def make_report(name, make_rows, fields, report_fields):
    """Replaces the associations with the rows of the report. `report_fields` describe what's inside `report`."""
    fields = fields + [dict(name='report', type='object'), dict(name='key', type='string'),
                       dict(name='title', type='string'), dict(name='kind', type='any')]

    def func(package):
        package.pkg.descriptor.update({
            'name': name,
            'collated-schema:%s:report' % name: dict(fields=report_fields),
            'resources': [dict(name=name, path='data/%s.csv' % name, schema=dict(fields=fields))],
        })
        yield package.pkg
        for associations in package:
            yield make_rows(associations)
    return func


def load_associations(columns):
    return DF.Flow(
        DF.load('env://DPP_DB_ENGINE', table='guidestar_processed', name='guidestar'),
        DF.select_fields(columns),
    )
