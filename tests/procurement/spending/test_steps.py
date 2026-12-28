import datetime

from datapackage_pipelines_budgetkey.pipelines.procurement.spending.check_reports import find_bad_reports
from datapackage_pipelines_budgetkey.pipelines.procurement.spending.fill_missing_amounts import process_row


def process(row, resource='contracts'):
    return process_row(row, 0, dict(name=resource), 0, dict(resource='contracts'), {})


def fill(executed, *payments):
    row = process(dict(executed=executed, payments=[dict(executed=x) for x in payments]))
    return row['executed'], [payment['executed'] for payment in row['payments']]


def test_missing_amounts_are_the_last_known_ones():
    assert fill(20, 10.0, None, 20.0, None) == (20, [10, 10, 20, 20])
    assert fill(None, None, None) == (0, [0, 0])
    assert fill(5, None, 5.0) == (5, [0, 5])
    assert fill(0, 7.0, 0.0) == (0, [7, 0])


def test_other_resources_are_left_alone():
    assert process(dict(tender_id='1'), 'tenders') == dict(tender_id='1')


def test_find_bad_reports():
    def report(date, rows, left_out=None):
        return {'report-date': date and datetime.date.fromisoformat(date), 'report-executed-rows': rows,
                'left-out': left_out}
    reports = [report('2026-12-01', 5), report('2026-11-01', 0), report('2026-10-01', None),
               report('2020-01-01', 0), report(None, None), report('2026-12-01', None, 'bad-copy: x')]
    assert find_bad_reports(reports, 180, datetime.date(2026, 12, 27)) == (reports[:3], reports[1:3])
