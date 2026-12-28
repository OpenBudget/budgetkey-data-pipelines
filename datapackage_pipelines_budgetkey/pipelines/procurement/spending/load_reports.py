"""Loads all the contract reports: keeps a copy of each file, reads it, and writes the orders in all of them to the DB.

The source of everything is the archive (see report_archive.py): the files, and for the older reports that aren't
published any more, the rows that were once loaded from them. Rows that are only in the DB are added to the archive
before the table is replaced, so it can always be rebuilt.

Every run reads all the files again and replaces the whole table at once. So a new header in report_columns.py, a fix
in the way that rows are read or a file that was corrected in the archive apply to all the reports in the next run.
"""
import collections
import datetime
import logging
import os

import dataflows as DF
from sqlalchemy import MetaData, Table, create_engine, func, inspect, select

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic
from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_archive
from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_workbook import (
    AMOUNTS, DATES, ROW_FIELDS, describe, read_report)
from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_period import report_period
from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_reviews import (
    corrected_period, file_hash, left_out, read_reviews)

TYPES = dict({field: 'number' for field in AMOUNTS}, **{field: 'date' for field in DATES}, sensitive_order='boolean')

REPORT_FIELDS = ['report-url', 'report-title', 'report-publisher', 'report-date', 'report-year', 'report-period']
ROW_TYPES = {name: TYPES.get(name, 'string') for name in ROW_FIELDS + REPORT_FIELDS}
ROWS_SCHEMA = {
    'fields': [dict(name=name, type=type) for name, type in ROW_TYPES.items()],
    'primaryKey': ['report-url', 'order_id', 'budget_code'],
}

# What happened with each of the reports, including the ones that couldn't be loaded.
STATUS_SCHEMA = {
    'fields': [
        dict(name='report-url', type='string'),
        dict(name='report-title', type='string'),
        dict(name='report-publisher', type='string'),
        dict(name='report-subunit', type='string'),
        dict(name='report-date', type='date'),
        dict(name='report-year', type='integer'),
        dict(name='report-period', type='integer'),
        dict(name='report-file', type='string', description='Our copy of the file, which is the one that is loaded'),
        dict(name='file-hash', type='string'),
        dict(name='left-out', type='string', description='Why it is not loaded on purpose: see report_reviews.csv'),
        dict(name='load-error', type='string', description='Why no row was loaded'),
        dict(name='report-sheets', type='integer'),
        dict(name='report-rows', type='integer', description='Orders that were loaded'),
        dict(name='report-executed-rows', type='integer', description='Orders with a paid amount other than zero'),
        dict(name='report-bad-rows', type='integer', description='Rows that could not be loaded'),
        dict(name='bad-rows-reasons', type='string'),
        dict(name='missing-columns', type='string', description='Expected columns that the report does not have'),
        dict(name='unknown-headers', type='string', description='Headers that report_columns.py does not know'),
    ],
}

# A run that lost more than this part of the table is a bug, and doesn't replace it
MIN_SIZE = 0.8


def by_period(report):
    """Later reports come last, as the later amounts are the ones that count"""
    return (report['report-year'] or 0, report['report-period'] or 5, report['report-date'] or datetime.date.min)


def load_report(report, status, reviews):
    """Yields the rows of one report, and describes it in `status`"""
    url = report['report-url']
    status.update(report, **{'report-file': report_archive.url_in_archive(url)})
    try:
        content = report_archive.read(url)
        status['file-hash'] = file_hash(content)
        status['left-out'] = left_out(reviews, url, status['file-hash'])
        if status['left-out']:
            return
        period = corrected_period(reviews, url, status['file-hash'])
        if period:
            report = dict(report, **{'report-year': period[0], 'report-period': period[1]})
            status.update(report)
        result = read_report(content, url)
    except Exception as e:
        logging.exception('Failed to read %s', url)
        status['load-error'] = 'Failed to read: %r' % e
        return
    status.update({
        'load-error': result.error,
        'report-sheets': result.sheets,
        'report-rows': len(result.rows),
        'report-executed-rows': sum(1 for row in result.rows if row['executed']),
        'report-bad-rows': sum(result.dropped.values()),
        'bad-rows-reasons': describe(result.dropped) or None,
        'missing-columns': ', '.join(result.missing) or None,
        'unknown-headers': ' | '.join(header[:60] for header in result.unknown[:30]) or None,
    })
    constants = {name: str(report[name]) if report[name] is not None else None for name in REPORT_FIELDS}
    for row in result.rows:
        yield dict(row, **constants)


class CurrentTable:
    """The rows that the previous run loaded"""

    def __init__(self, engine, name):
        self.engine = engine
        self.table = Table(name, MetaData(), autoload_with=engine) if inspect(engine).has_table(name) else None

    def query(self, statement):
        with self.engine.connect() as conn:
            return conn.execute(statement).fetchall()

    def count(self):
        return self.query(select(func.count()).select_from(self.table))[0][0] if self.table is not None else 0

    def urls(self):
        if self.table is None:
            return []
        return sorted(url for url, in self.query(select(self.table.c['report-url']).distinct()))

    def rows(self, url):
        columns = [self.table.c[name] for name in ROW_TYPES]
        rows = self.query(select(*columns).where(self.table.c['report-url'] == url)
                          .order_by(self.table.c.order_id, self.table.c.budget_code))
        return [dict(zip(ROW_TYPES, row)) for row in rows]


def archive_current_rows(current, readable):
    """Adds to the archive the rows of the reports that we have no file of"""
    missing = report_archive.urls_without_rows(url for url in current.urls() if url not in readable)
    logging.info('%d reports have rows in the DB and nothing in the archive', len(missing))
    for url in missing:
        report_archive.archive_rows(url, current.rows(url), ROW_TYPES)


def load_archived_rows(name, content_hash, rows, status, reviews):
    """Yields the rows of a report that we have no file of, and describes it in `status`"""
    report = {field: rows[0][field] for field in REPORT_FIELDS}
    date = report['report-date'] and datetime.date.fromisoformat(report['report-date'][:10])
    year, period = corrected_period(reviews, report['report-url'], content_hash) or report_period(
        report['report-title'] or '', report['report-url'], date)
    status.update(report, **{
        'report-date': date, 'report-year': year, 'report-period': period, 'report-file': name,
        'file-hash': content_hash, 'left-out': left_out(reviews, report['report-url'], content_hash),
    })
    if status['left-out']:
        return
    status.update({
        'report-rows': len(rows), 'report-executed-rows': sum(1 for row in rows if row['executed']),
    })
    for row in rows:
        row.update({'report-year': year and str(year), 'report-period': period and str(period)})
        yield row


def load_reports(resource, status_resource, current):
    statuses = []
    reviews = read_reviews()

    def new_status():
        statuses.append(dict.fromkeys(field['name'] for field in STATUS_SCHEMA['fields']))
        return statuses[-1]

    def rows(reports):
        reports = sorted({report['report-url']: report for report in reports}.values(), key=by_period)
        errors = report_archive.archive_reports([report['report-url'] for report in reports])
        readable = set(report['report-url'] for report in reports) - set(errors)
        count = 0
        archive_current_rows(current, readable)
        only_rows = set()
        for name, content_hash, archived in report_archive.read_archived_rows(ROW_TYPES):
            if archived[0]['report-url'] in readable:
                continue                                        # We have the file by now
            only_rows.add(archived[0]['report-url'])
            for row in load_archived_rows(name, content_hash, archived, new_status(), reviews):
                count += 1
                yield row
        for report in reports:
            if report['report-url'] in only_rows:
                continue
            if report['report-url'] in errors:
                new_status().update(report, **{
                    'load-error': errors[report['report-url']],
                    'left-out': left_out(reviews, report['report-url'], None),
                })
                continue
            for row in load_report(report, new_status(), reviews):
                count += 1
                yield row
        logging.info('Loaded %d rows. Reports: %r', count, collections.Counter(
            'left out' if status['left-out'] else 'failed' if status['load-error'] else 'loaded'
            for status in statuses))
        assert count >= current.count() * MIN_SIZE, 'Only %d rows were loaded, instead of %d' % (count, current.count())

    def load(package: DF.PackageWrapper):
        package.pkg.descriptor['resources'] = [
            dict(name=name, path='data/%s.csv' % name, profile='tabular-data-resource', schema=schema)
            for name, schema in ((resource, ROWS_SCHEMA), (status_resource, STATUS_SCHEMA))
        ]
        package.pkg.commit()
        yield package.pkg
        for reports in package:
            yield rows(reports)
        yield iter(statuses)

    return load


def flow(parameters, *_):
    resource, status_resource = parameters['resource'], parameters['status-resource']
    engine = os.environ['DPP_DB_ENGINE']
    return DF.Flow(
        DF.load(parameters['reports']),
        load_reports(resource, status_resource, CurrentTable(create_engine(engine), parameters['table'])),
        DF.update_resource(None, **{'dpp:streaming': True}),
        dump_to_sql_atomic({
            parameters['table']: {'resource-name': resource},
            parameters['status-table']: {'resource-name': status_resource},
        }, engine=engine),
        # The rows are read from the DB from here on. The statuses are small, and are saved with the datapackage.
        DF.filter_rows(lambda row: False, resources=resource),
    )
