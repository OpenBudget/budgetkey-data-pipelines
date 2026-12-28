import datetime

import pytest

from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_quality as Q
from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_reviews as V

GOOD = dict(orders=100, with_executed=100, paid=70, ils=100, overpaid=2, without_volume=0, without_supplier=0,
            without_date=0, newest_order=datetime.date(2025, 3, 30), content='1', known_paid=50, paid_lost=1,
            paid_less=5, known_volume=80, volume_changed=5, odd_values=0, known_date=80, other_date=1,
            known_supplier=80, other_supplier=1)


def status(**values):
    return dict({
        'report-url': 'a', 'report-title': 'דוח', 'report-publisher': 'משרד', 'report-year': 2025, 'report-period': 1,
        'report-file': 'a.xlsx', 'file-hash': 'h', 'left-out': None, 'load-error': None, 'report-rows': 100,
        'bad-rows-reasons': None, 'missing-columns': None, 'unknown-headers': None,
    }, **{name.replace('_', '-'): value for name, value in values.items()})


def failed(measures={}, **values):
    return set(Q.find_failures(status(**values), dict(GOOD, **measures)))


def test_good_report():
    assert failed() == set()


@pytest.mark.parametrize('measures, test', [
    (dict(paid=0), 'nothing-paid'),
    (dict(with_executed=30), 'nothing-paid'),
    (dict(overpaid=30), 'overpaid'),
    (dict(without_volume=20), 'no-volume'),
    (dict(without_supplier=40), 'no-suppliers'),
    (dict(without_date=100), 'no-dates'),
    (dict(paid_lost=40), 'paid-lost'),
    (dict(paid_less=45), 'paid-less'),
    (dict(volume_changed=70), 'ordered-changed'),
    (dict(odd_values=90), 'shifted-columns'),
    (dict(other_date=40), 'other-dates'),
    (dict(other_supplier=40), 'other-suppliers'),
    (dict(newest_order=datetime.date(2025, 6, 28)), 'orders-after-period'),
    (dict(newest_order=datetime.date(2024, 3, 28)), 'old-orders'),
])
def test_measures(measures, test):
    assert failed(measures) == {test}


def test_few_orders_say_nothing():
    assert failed(dict(orders=5, with_executed=5, paid=0, ils=5, overpaid=5, known_paid=5, paid_lost=5)) == set()


def test_status():
    assert failed(bad_rows_reasons='no budget code (30), amount (1)') == {'dropped-rows'}
    assert failed(bad_rows_reasons='sensitive order (30), amount (1)') == set()
    assert failed(missing_columns='executed', unknown_headers='חדש') == {'missing-columns', 'unknown-headers'}
    assert failed(report_year=None) == {'no-period'}
    failures = Q.find_failures(status(load_error='a: No header row\nb: No data', unknown_headers='חדש'), None)
    assert failures == {'not-loaded': 'a: No header row; b: No data. Unknown headers: חדש'}


def test_period_end():
    assert Q.period_end(2025, 1) == datetime.date(2025, 3, 31)
    assert Q.period_end(2025, 4) == Q.period_end(2025, None) == datetime.date(2025, 12, 31)


def test_same_file_for_two_periods():
    statuses = [status(), status(report_url='b', report_period=2), status(report_url='c')]
    rows = list(Q.failed_reports(statuses, {url: GOOD for url in 'abc'}, {}))
    assert [row['failed-tests'] for row in rows] == [
        'same-as-another-period: Same as the report of 2025/%s' % period for period in (2, 1, 2)]
    # Copies of the same report are fine
    assert list(Q.failed_reports(statuses[::2], {url: GOOD for url in 'ac'}, {})) == []


def test_reviews():
    def needs_review(verdict, tests, file_hash='h'):
        reviews = {('a', file_hash): V.Review(verdict, tests, 'סיבה', None)}
        row, = Q.failed_reports([status()], {'a': dict(GOOD, paid=0, overpaid=30)}, reviews)
        return row['needs-review'], row['review']
    assert needs_review('correct', {'nothing-paid', 'overpaid'}) == (None, 'סיבה')
    assert needs_review('correct', {'overpaid'}) == ('nothing-paid', 'סיבה')
    assert needs_review('correct', {'nothing-paid', 'overpaid'}, 'old') == ('nothing-paid overpaid', None)
    assert list(Q.failed_reports([status(left_out='bad-copy: x')], {}, {})) == []


def test_left_out():
    reviews = {('a', 'h'): V.Review('bad-copy', set(), 'x', None), ('b', ''): V.Review('unusable', set(), 'y', None),
               ('c', 'h'): V.Review('correct', set(), 'z', None)}
    assert V.left_out(reviews, 'a', 'h') == 'bad-copy: x'
    assert V.left_out(reviews, 'a', 'new') is None
    assert V.left_out(reviews, 'b', None) == 'unusable: y'
    assert V.left_out(reviews, 'c', 'h') is None


def test_reviews_file():
    V.read_reviews()
