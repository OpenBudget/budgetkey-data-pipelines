"""Quality tests for the contract reports: finds the ones that were loaded wrong, or that are wrong to begin with.

Each report is tested by itself, and against the previous reports that have the same orders. A failed test is not
always an error, so someone has to check each report that fails: see .claude/skills/contract-report-review. What they
found is in report_reviews.csv, and these reports don't come up again.

The thresholds are based on all the reports until the end of 2026. When a test fails for many reports that turn out to
be correct, change the test and don't review them one by one.
"""
import collections
import datetime
import logging
import os
import re

import dataflows as DF
from sqlalchemy import create_engine, text

from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_reviews import (
    CORRECT, read_reviews)

# Measures all the reports together (about 3 minutes). `history` has the amounts that each order had in the previous
# period in which it was reported. An annual report comes after the fourth quarter, as period 5. `usual` has the date and
# the supplier of each order in most of the reports: these never change.
MEASURES = '''
    with orders as (
        select "report-url" as url, order_id, budget_code, executed, volume, currency, supplier_name, order_date,
               ltrim(supplier_code, '0') as supplier,
               coalesce("report-year"::int, 0) * 10 + coalesce("report-period"::int, 5) as period
        from {table}
    ), known as (
        select order_id, budget_code, period, max(executed) as executed, max(volume) as volume
        from orders group by 1, 2, 3
    ), history as (
        select order_id, budget_code, period, lag(executed) over previous as executed,
               lag(volume) over previous as volume
        from known window previous as (partition by order_id, budget_code order by period)
    ), usual as (
        select order_id, budget_code, mode() within group (order by order_date) as order_date,
               mode() within group (order by supplier) as supplier
        from orders group by 1, 2 having count(distinct url) > 2
    )
    select url,
        count(*) as orders,
        count(orders.executed) as with_executed,
        count(*) filter (where orders.executed <> 0) as paid,
        count(*) filter (where currency = 'ILS') as ils,
        count(*) filter (where currency = 'ILS' and orders.executed > orders.volume * 1.05 + 10) as overpaid,
        count(*) filter (where orders.volume = 0) as without_volume,
        count(*) filter (where supplier_name is null) as without_supplier,
        count(*) filter (where orders.order_date is null) as without_date,
        percentile_disc(0.99) within group (order by orders.order_date) as newest_order,
        sum(hashtext(concat_ws('|', order_id, budget_code, orders.executed, orders.volume))::bigint)::text as content,
        count(*) filter (where history.executed > 1) as known_paid,
        count(*) filter (where history.executed > 1 and coalesce(orders.executed, 0) = 0) as paid_lost,
        count(*) filter (where history.executed > 1
                         and coalesce(orders.executed, 0) < history.executed * 0.99) as paid_less,
        count(*) filter (where history.volume > 0) as known_volume,
        count(*) filter (where history.volume > 0
                         and abs(orders.volume - history.volume) > history.volume * 0.1 + 1) as volume_changed,
        count(*) filter (where not currency ~ '^[^0-9.]{{1,5}}$' or supplier_name ~ '^[0-9.,-]+$') as odd_values,
        count(*) filter (where orders.order_date is not null and usual.order_date is not null) as known_date,
        count(*) filter (where orders.order_date <> usual.order_date) as other_date,
        count(*) filter (where orders.supplier is not null and usual.supplier is not null) as known_supplier,
        count(*) filter (where orders.supplier <> usual.supplier) as other_supplier
    from orders join history using (order_id, budget_code, period) left join usual using (order_id, budget_code)
    group by url
'''

# Shares of a few orders say nothing
MIN_ORDERS = 10
MIN_KNOWN_ORDERS = 20

COUNT = re.compile(r'(.+) \(([0-9]+)\)')


def period_end(year, period):
    period = period or 4
    return datetime.date(year + period // 4, period % 4 * 3 + 1, 1) - datetime.timedelta(days=1)


def dropped_rows(status):
    """Sensitive orders are dropped on purpose, so they don't count"""
    reasons = [COUNT.fullmatch(reason) for reason in (status['bad-rows-reasons'] or '').split(', ') if reason]
    return sum(int(reason.group(2)) for reason in reasons if reason.group(1) != 'sensitive order')


def find_failures(status, measures, other_periods=()):
    """Returns {test: what's wrong}. `other_periods` are the ones of other reports with exactly the same amounts."""
    failures = {}

    def share_test(name, part, total, limit, message, minimum=MIN_ORDERS):
        part, total = measures[part], measures[total]
        if total >= minimum and part > total * limit:
            failures[name] = '%d%% %s (%d of %d)' % (100 * part // total, message, part, total)

    if status['load-error']:
        details = status['load-error'].replace('\n', '; ')
        if status['unknown-headers']:
            details += '. Unknown headers: ' + status['unknown-headers']
        return {'not-loaded': details}
    if status['missing-columns']:
        failures['missing-columns'] = status['missing-columns']
    if status['unknown-headers']:
        failures['unknown-headers'] = status['unknown-headers']
    dropped = dropped_rows(status)
    if dropped >= 5 and dropped > 0.05 * ((status['report-rows'] or 0) + dropped):
        failures['dropped-rows'] = status['bad-rows-reasons']
    if not measures:
        return failures

    orders = measures['orders']
    if orders >= MIN_ORDERS and (measures['paid'] < 0.01 * orders or measures['with_executed'] < 0.5 * orders):
        failures['nothing-paid'] = 'Only %d of %d orders have a paid amount' % (measures['paid'], orders)
    share_test('overpaid', 'overpaid', 'ils', 0.15, 'of the orders in shekels were paid more than their value')
    share_test('no-volume', 'without_volume', 'orders', 0.1, 'of the orders have no value')
    share_test('no-suppliers', 'without_supplier', 'orders', 0.2, 'of the orders have no supplier name')
    share_test('no-dates', 'without_date', 'orders', 0.5, 'of the orders have no date')
    share_test('paid-lost', 'paid_lost', 'known_paid', 0.3,
               'of the orders that were paid before have no paid amount', MIN_KNOWN_ORDERS)
    share_test('paid-less', 'paid_less', 'known_paid', 0.7,
               'of the orders that were paid before have a smaller paid amount', MIN_KNOWN_ORDERS)
    share_test('ordered-changed', 'volume_changed', 'known_volume', 0.6,
               'of the known orders have another value', MIN_KNOWN_ORDERS)
    share_test('shifted-columns', 'odd_values', 'orders', 0.1,
               'of the orders have a number as their currency or supplier')
    share_test('other-dates', 'other_date', 'known_date', 0.2,
               'of the known orders have another date in most reports', MIN_KNOWN_ORDERS)
    share_test('other-suppliers', 'other_supplier', 'known_supplier', 0.2,
               'of the known orders have another supplier in most reports', MIN_KNOWN_ORDERS)

    if not status['report-year']:
        failures['no-period'] = status['report-title']
    elif measures['newest_order'] and orders >= MIN_ORDERS:
        days = (measures['newest_order'] - period_end(status['report-year'], status['report-period'])).days
        if days > 45:
            failures['orders-after-period'] = 'Has orders from %s' % measures['newest_order']
        elif days < -183 and orders >= 50:
            failures['old-orders'] = 'The newest orders are from %s' % measures['newest_order']
    if other_periods and orders >= 5:
        failures['same-as-another-period'] = 'Same as the report of %s' % ', '.join(sorted(other_periods))
    return failures


def failed_reports(statuses, measures, reviews):
    """Yields the reports that failed a test. `needs-review` are the tests that nobody has checked yet."""
    def period(status):
        return '%s/%s' % (status['report-year'], status['report-period'] or 'all')

    periods = collections.defaultdict(set)
    for status in statuses:
        measured = measures.get(status['report-url'])
        if measured:
            periods[measured['orders'], measured['content']].add(period(status))
    for status in statuses:
        if status['left-out']:
            continue
        measured = measures.get(status['report-url'])
        others = periods[measured['orders'], measured['content']] - {period(status)} if measured else ()
        failures = find_failures(status, measured, others)
        if not failures:
            continue
        review = reviews.get((status['report-url'], status['file-hash'] or ''))
        accepted = review.tests if review is not None and review.verdict == CORRECT else set()
        yield dict(
            {name: status[name] for name in STATUS_FIELDS},
            **{'failed-tests': '\n'.join('%s: %s' % item for item in failures.items()),
               'needs-review': ' '.join(name for name in failures if name not in accepted) or None,
               'review': review and review.reason}
        )


STATUS_FIELDS = {
    'report-url': 'string', 'report-title': 'string', 'report-publisher': 'string', 'report-year': 'integer',
    'report-period': 'integer', 'report-file': 'string', 'file-hash': 'string', 'report-rows': 'integer',
}
SCHEMA = {
    'fields': [dict(name=name, type=type) for name, type in STATUS_FIELDS.items()] + [
        dict(name='failed-tests', type='string', description='A line for each test, with what is wrong'),
        dict(name='needs-review', type='string', description='The failed tests that were not checked, if any'),
        dict(name='review', type='string', description='What we found when we checked it'),
    ],
}


def measure(engine, table):
    with engine.connect() as conn:
        return {row['url']: dict(row) for row in conn.execute(text(MEASURES.format(table=table))).mappings()}


def flow(parameters, *_):
    def test(package: DF.PackageWrapper):
        package.pkg.descriptor['resources'] = [
            dict(name='reports-quality', path='data/reports-quality.csv', profile='tabular-data-resource',
                 schema=SCHEMA)
        ]
        package.pkg.commit()
        yield package.pkg
        for rows in package:
            statuses = list(rows)
        failed = list(failed_reports(statuses, measure(create_engine(os.environ['DPP_DB_ENGINE']), parameters['table']),
                                   read_reviews()))
        tests = collections.Counter(name for row in failed for name in (row['needs-review'] or '').split())
        logging.info('%d of the %d reports failed a test, %d were left out. Not reviewed yet: %d. By test: %s',
                     len(failed), len(statuses), sum(1 for status in statuses if status['left-out']),
                     sum(1 for row in failed if row['needs-review']), dict(tests.most_common()))
        yield iter(failed)

    return DF.Flow(
        DF.load(parameters['reports'], resources=parameters['status-resource']),
        test,
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
