import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.reports.all_reports import all_reports


def report(key, kind, **special):
    return dict(special, key=key, title='כותרת', kind=kind)


def test_all_reports():
    results, package, _ = DF.Flow(
        [report('ngo-district-report/חיפה', 'district', district='חיפה', report=dict(total=dict(count=7)))],
        DF.update_resource(-1, name='ngo-district-report'),
        [report('ngo-activity-report/דת', 'fieldofactivity', field_of_activity='דת', field_of_activity_display=None,
                report=dict(total=dict(total_amount=3), is_new_org=dict(total_amount=1)))],
        DF.update_resource(-1, name='ngo-activity-report'),
        all_reports(),
    ).results()
    assert results == [[
        dict(key='ngo-district-report/חיפה', title='כותרת', kind='district', score=17,
             details=dict(district='חיפה', report=dict(total=dict(count=7)))),
        dict(key='ngo-activity-report/דת', title='כותרת', kind='fieldofactivity', score=13,
             details=dict(field_of_activity='דת', field_of_activity_display=None,
                          report=dict(total=dict(total_amount=3), is_new_org=dict(total_amount=1)))),
    ]]
    # The hash that decides what's indexed again is of the text of `details`, so the order inside it matters
    assert list(results[0][1]['details']) == ['field_of_activity', 'field_of_activity_display', 'report']

    resource, = package.descriptor['resources']
    assert resource['name'] == 'reports'
    assert resource['schema']['primaryKey'] == ['key']
    attributes = {field['name']: {k: v for k, v in field.items() if k.startswith('es:')}
                  for field in resource['schema']['fields']}
    assert attributes == {
        'key': {'es:keyword': True}, 'kind': {'es:keyword': True}, 'title': {'es:title': True},
        'details': {'es:schema': {}, 'es:index': False}, 'score': {'es:score-column': True},
    }
    described = package.descriptor['collated-schema:ngo-district-report:details']['fields']
    assert {field['name'] for field in described} == {'district', 'report'}
