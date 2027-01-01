"""The active associations of each district: how many, and in which fields of activity"""
import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.reports.ngos.ngo_report import (
    by_subset, groups_of_active, load_associations, make_report, most_common)

OUTPUT = '/var/datapackages/reports/ngo-districts'
COLUMNS = [
    'association_activity_region_districts', 'association_field_of_activity', 'association_status_active',
    'association_proper_management', 'association_has_article_46',
]
FIELDS = [dict(name='district', type='string', format='default')]
REPORT_FIELDS = [
    dict(name='activities', type='array', format='default'),
    dict(name='count', type='integer', format='default'),
    dict(name='subset', type='any', format='default'),
]


def summary(_, associations):
    return dict(
        activities=most_common(row['association_field_of_activity'] for row in associations),
        count=len(associations),
    )


def district_report(rows):
    for district, associations in groups_of_active(rows, lambda row: row['association_activity_region_districts'] or []):
        yield dict(
            district=district,
            report=by_subset(associations, ['has_article_46', 'proper_management', 'total'], summary),
            key='ngo-district-report/%s' % district,
            title='ארגונים הפעילים במחוז %s' % district,
            kind='district',
        )


def flow(*_):
    return DF.Flow(
        load_associations(COLUMNS),
        make_report('ngo-district-report', district_report, FIELDS, REPORT_FIELDS),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
