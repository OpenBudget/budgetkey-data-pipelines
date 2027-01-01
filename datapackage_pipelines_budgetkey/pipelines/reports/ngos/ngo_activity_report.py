"""The active associations of each field of activity: how many, where, and their turnover, employees and volunteers"""
from statistics import median

import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.reports.ngos.ngo_report import (
    by_subset, groups_of_active, load_associations, make_report, most_common)

OUTPUT = '/var/datapackages/reports/ngo-activity'
COLUMNS = [
    'association_field_of_activity', 'association_field_of_activity_display', 'association_primary_field_of_activity',
    'association_activity_region_districts', 'association_yearly_turnover', 'association_num_of_employees',
    'association_num_of_volunteers', 'association_status_active', 'association_proper_management',
    'association_has_article_46', 'association_is_new_org',
]
FIELDS = [
    dict(name='field_of_activity', type='string', format='default'),
    dict(name='primary_field_of_activity', type='string'),
    dict(name='field_of_activity_display', type='string'),
]
REPORT_FIELDS = [
    dict(name='association_num_of_employees', type='number', format='default'),
    dict(name='association_num_of_volunteers', type='number', format='default'),
    dict(name='association_activity_region_districts', type='array', format='default'),
    dict(name='total_amount', type='integer', format='default'),
    dict(name='yearly_turnover_median_in_field', type='number', format='default', decimalChar='.', groupChar=''),
    dict(name='yearly_turnover_total_in_field', type='number', format='default'),
    dict(name='subset', type='any', format='default'),
]


def summary(subset, associations):
    """Only the total has the turnover, the employees and the volunteers. In the other subsets they're empty."""
    def calculate(func, column):
        values = [row[column] for row in associations if row[column] is not None]
        return float(func(values)) if values and subset == 'total' else None

    return dict(
        association_activity_region_districts=most_common(
            district for row in associations for district in row['association_activity_region_districts'] or []),
        association_num_of_employees=calculate(sum, 'association_num_of_employees'),
        association_num_of_volunteers=calculate(sum, 'association_num_of_volunteers'),
        total_amount=len(associations),
        yearly_turnover_median_in_field=calculate(median, 'association_yearly_turnover'),
        yearly_turnover_total_in_field=calculate(sum, 'association_yearly_turnover'),
    )


def last(associations, column):
    return next((row[column] for row in reversed(associations) if row[column] is not None), None)


def activity_report(rows):
    for activity, associations in groups_of_active(rows, lambda row: [row['association_field_of_activity']]):
        display = last(associations, 'association_field_of_activity_display')
        yield dict(
            field_of_activity=activity,
            primary_field_of_activity=last(associations, 'association_primary_field_of_activity'),
            field_of_activity_display=display,
            report=by_subset(associations, ['has_article_46', 'is_new_org', 'proper_management', 'total'], summary),
            key='ngo-activity-report/%s' % activity,
            title='ארגונים הפעילים בתחום %s' % display,
            kind='fieldofactivity',
        )


def flow(*_):
    return DF.Flow(
        load_associations(COLUMNS),
        make_report('ngo-activity-report', activity_report, FIELDS, REPORT_FIELDS),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
