import datetime

from datapackage_pipelines_budgetkey.pipelines.procurement.spending.check_reports import find_bad_reports


def test_find_bad_reports():
    def report(date, rows, left_out=None):
        return {'report-date': date and datetime.date.fromisoformat(date), 'report-executed-rows': rows,
                'left-out': left_out}
    reports = [report('2026-12-01', 5), report('2026-11-01', 0), report('2026-10-01', None),
               report('2020-01-01', 0), report(None, None), report('2026-12-01', None, 'bad-copy: x')]
    assert find_bad_reports(reports, 180, datetime.date(2026, 12, 27)) == (reports[:3], reports[1:3])
