"""Fails when too many of the recent reports couldn't be loaded, or say nothing about payments: most likely the
offices moved to a new template, whose headers should be added to report_columns.py.

It's a pipeline on its own that nothing depends on, so a failure here is only a sign for us.
"""
import datetime
import logging

import dataflows as DF


def find_bad_reports(reports, days, today=None):
    """Returns (recent reports, the bad ones among them)"""
    since = (today or datetime.date.today()) - datetime.timedelta(days=days)
    recent = [report for report in reports
              if report['report-date'] and report['report-date'] >= since and not report['left-out']]
    return recent, [report for report in recent if not report['report-executed-rows']]


def check(days, max_bad_share):
    def func(rows):
        reports = list(rows)
        recent, bad = find_bad_reports(reports, days)
        for report in bad:
            logging.warning('%s (%s): %s; missing: %s; unknown headers: %s; %s', report['report-title'],
                            report['report-date'], report['load-error'] or 'No paid amounts',
                            report['missing-columns'], report['unknown-headers'], report['report-url'])
        unknown = sorted(set(report['unknown-headers'] for report in recent if report['unknown-headers']))
        logging.info('Unknown headers in the recent reports: %s', '\n'.join(unknown) or 'none')
        summary = '%d of the %d reports of the last %d days have no paid amounts' % (len(bad), len(recent), days)
        assert len(bad) <= max_bad_share * len(recent), summary
        logging.info(summary)
        yield from bad
    return func


def flow(parameters, *_):
    return DF.Flow(
        DF.load(parameters['reports'], resources=parameters['status-resource']),
        check(parameters['days'], parameters['max-bad-share']),
        DF.update_resource(-1, name='bad-reports', path='data/bad-reports.csv', **{'dpp:streaming': True}),
    )
