from decimal import Decimal

import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.reports.ngos.ngo_activity_report import (
    FIELDS, REPORT_FIELDS, activity_report)
from datapackage_pipelines_budgetkey.pipelines.reports.ngos.ngo_district_report import district_report
from datapackage_pipelines_budgetkey.pipelines.reports.ngos.ngo_report import make_report

YES, NO = 'יש אישור', 'אין אישור'


def association(activity='ספורט', districts=('חיפה',), active=True, proper=NO, article_46=NO, new=False, **more):
    return dict(dict(
        association_field_of_activity=activity,
        association_field_of_activity_display='תחום ה%s' % activity,
        association_primary_field_of_activity='ראשי',
        association_activity_region_districts=None if districts is None else list(districts),
        association_yearly_turnover=None, association_num_of_employees=None, association_num_of_volunteers=None,
        association_status_active=active, association_proper_management=proper,
        association_has_article_46=article_46, association_is_new_org=new,
    ), **more)


def test_activity_subsets():
    row, = activity_report([
        association(proper=YES, article_46=YES),
        association(proper=YES),
        association(new=True, proper=None, article_46=None),
        association(active=False, proper=YES, new=True),
        association(active=None, proper=YES, new=True),
    ])
    assert {subset: numbers['total_amount'] for subset, numbers in row['report'].items()} == dict(
        total=3, proper_management=2, has_article_46=1, is_new_org=1)
    assert (row['field_of_activity'], row['field_of_activity_display'], row['primary_field_of_activity']) == (
        'ספורט', 'תחום הספורט', 'ראשי')
    assert (row['key'], row['title'], row['kind']) == (
        'ngo-activity-report/ספורט', 'ארגונים הפעילים בתחום תחום הספורט', 'fieldofactivity')


def test_a_subset_without_associations_is_left_out():
    activity, = activity_report([association()])
    district, = district_report([association(new=True)])
    assert list(activity['report']) == ['total']
    assert list(district['report']) == ['total']    # New associations aren't a subset of the districts


def test_amounts_are_only_in_the_total_and_skip_missing_values():
    def amounts(turnover, employees, **more):
        return association(association_yearly_turnover=turnover, association_num_of_employees=employees, **more)

    row, = activity_report([
        amounts(Decimal('100.5'), Decimal('2'), proper=YES),
        amounts(Decimal('0'), None),
        amounts(None, Decimal('3')),
        amounts(Decimal('10'), Decimal('0')),
        amounts(Decimal('20'), None),
        amounts(Decimal('1000'), Decimal('1000'), active=False),
    ])
    total, proper = row['report']['total'], row['report']['proper_management']
    assert total['yearly_turnover_total_in_field'] == 130.5
    assert total['yearly_turnover_median_in_field'] == 15      # Of 0, 10, 20 and 100.5
    assert total['association_num_of_employees'] == 5
    assert total['association_num_of_volunteers'] is None      # None of them reported it, and that isn't zero
    assert proper['total_amount'] == 1
    assert [proper[k] for k in ('yearly_turnover_total_in_field', 'yearly_turnover_median_in_field',
                                'association_num_of_employees')] == [None, None, None]


def test_districts_of_an_activity():
    row, = activity_report([
        association(districts=['הצפון', 'חיפה']),
        association(districts=None),
        association(districts=[]),
        association(districts=['ארצי', 'חיפה']),
    ])
    total = row['report']['total']
    assert total['total_amount'] == 4
    # Haifa is the most common. The other two are equal, and stay in the order of the associations
    assert total['association_activity_region_districts'] == [('חיפה', 2), ('הצפון', 1), ('ארצי', 1)]


def test_activities_are_sorted_and_the_last_name_is_used():
    rows = list(activity_report([
        association('ספורט', association_field_of_activity_display='ראשון'),
        association(None, association_field_of_activity_display=None, association_primary_field_of_activity=None),
        association('דת'),
        association('ספורט', association_field_of_activity_display='אחרון'),
        association('ספורט', association_field_of_activity_display=None),
    ]))
    assert [row['key'].split('/')[1] for row in rows] == ['None', 'דת', 'ספורט']
    assert [row['field_of_activity_display'] for row in rows] == [None, 'תחום הדת', 'אחרון']


def test_districts():
    rows = list(district_report([
        association('ספורט', ['חיפה', 'הצפון'], article_46=YES),
        association('דת', ['חיפה'], proper=YES),
        association(None, ['חיפה']),
        association('דת', ['חיפה'], proper=YES),
        association('דת', None),
        association('דת', []),
        association('דת', ['ירושלים'], active=False),
    ]))
    assert [row['district'] for row in rows] == ['הצפון', 'חיפה']
    assert rows[1] == dict(
        district='חיפה', key='ngo-district-report/חיפה', title='ארגונים הפעילים במחוז חיפה', kind='district',
        report=dict(
            has_article_46=dict(activities=[('ספורט', 1)], count=1),
            proper_management=dict(activities=[('דת', 2)], count=2),
            total=dict(activities=[('דת', 2), ('ספורט', 1)], count=4),
        ))


def test_the_report_replaces_the_associations():
    results, package, _ = DF.Flow(
        [association(), association('דת')],
        make_report('ngo-activity-report', activity_report, FIELDS, REPORT_FIELDS),
    ).results()
    resource, = package.descriptor['resources']
    assert (package.descriptor['name'], resource['name'], resource['path']) == (
        'ngo-activity-report', 'ngo-activity-report', 'data/ngo-activity-report.csv')
    assert [field['name'] for field in resource['schema']['fields']] == [
        'field_of_activity', 'primary_field_of_activity', 'field_of_activity_display', 'report', 'key', 'title', 'kind']
    assert [row['field_of_activity'] for row in results[0]] == ['דת', 'ספורט']
    described = package.descriptor['collated-schema:ngo-activity-report:report']['fields']
    assert {field['name'] for field in described} == {'subset', *results[0][0]['report']['total']}
