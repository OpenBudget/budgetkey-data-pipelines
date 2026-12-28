"""Helps to review the contract reports that failed the quality tests. See SKILL.md. Run it from the repo's root.

    review.py list [--since 2024] [--test nothing-paid] [--full]    the reports that nobody has checked yet
    review.py show <url or part of it> [--rows 5]                   what's in the file and how it's read
    review.py compare <url or part of it>                           the same orders, in the reports before and after
    review.py download <url or part of it> <file>                   our copy of the file, to correct it
    review.py correct <url or part of it> <file> [options]          makes a copy with another header row
    review.py mark <url> <verdict> <reason> [--period 2024/3]       adds a review to report_reviews.csv

It only reads from the site and the bucket, and needs no credentials.
"""
import argparse
import collections
import csv
import datetime
import io
import json
import os
import sys
import urllib.parse
import urllib.request

import openpyxl

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', '..'))
sys.path.insert(0, ROOT)

from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_archive as A  # noqa: E402
from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_reviews as V  # noqa: E402
from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_workbook as W  # noqa: E402

BUCKET = 'https://ams3.digitaloceanspaces.com/budgetkey-files/'
HEADERS = {'User-Agent': 'Mozilla/5.0'}
STATUS = 'quarterly_contract_spending_reports_errors'
QUALITY = 'quarterly_contract_spending_reports_quality'
REPORTS = 'quarterly_contract_spending_reports'


def fetch(url):
    return urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=170).read()


def query(sql):
    """All the rows at once, as the API returns up to 1,000"""
    sql = 'select json_agg(x) as rows from (%s) x' % sql
    result = json.loads(fetch('https://next.obudget.org/api/query?' + urllib.parse.urlencode({'query': sql})))
    if 'rows' not in result:
        sys.exit('The query failed: %s' % str(result.get('error'))[:500])
    rows = result['rows'][0]['rows']
    return json.loads(rows) if isinstance(rows, str) else rows or []


def quote(value):
    return "'%s'" % value.replace("'", "''")


def period(row):
    return '%s/%s' % (row['report-year'], row['report-period'] or 'all')


def find(part):
    """The status of the one report whose URL has this in it, encoded or not"""
    plain = urllib.parse.unquote(part)
    rows = [row for row in query('select * from %s' % STATUS)
            if part in row['report-url'] or plain in urllib.parse.unquote(row['report-url'])]
    exact = [row for row in rows if row['report-url'] == part]
    if len(exact or rows) != 1:
        sys.exit('%d reports match:\n%s' % (len(rows), '\n'.join(row['report-url'] for row in rows[:20])))
    return (exact or rows)[0]


def is_file(status):
    return not (status['report-file'] or '').startswith(A.ROWS)


def content(status):
    name = A.ARCHIVE + A.file_name(status['report-url']) if is_file(status) else status['report-file']
    return fetch(BUCKET + urllib.parse.quote(name))


def cells(row):
    return ' | '.join(' '.join(str(cell).split())[:28] if cell is not None else '' for cell in row)


def list_reports(args):
    rows = [row for row in query('select * from %s where "needs-review" is not null' % QUALITY)
            if (row['report-year'] or 0) >= args.since and (not args.test or args.test in row['needs-review'].split())]
    rows.sort(key=lambda row: (row['needs-review'], row['report-publisher'] or '', period(row)))
    counts = collections.Counter(test for row in rows for test in row['needs-review'].split())
    print('%d reports to check. %s' % (len(rows), ', '.join('%s: %d' % item for item in counts.most_common())))
    for row in rows:
        print('\n%s, %s (%s, %s orders)\n  %s' % (
            row['report-publisher'], period(row), 'file' if is_file(row) else 'rows only', row['report-rows'] or 0,
            row['report-url']))
        for line in row['failed-tests'].split('\n'):
            print('  -', line if args.full else line[:200])


def show(args):
    status = find(args.report)
    for name, value in status.items():
        if value is not None:
            print('%-22s %s' % (name, str(value)[:1000]))
    if not is_file(status):
        print('\nWe have no file, only the rows that were once loaded from it')
        for row in query('select * from %s where "report-url" = %s limit %d' % (
                REPORTS, quote(status['report-url']), args.rows)):
            print(json.dumps(row, ensure_ascii=False))
        return
    data = content(status)
    for title, rows in W.read_sheets(data):
        rows = list(rows)
        found = W.find_headers(iter(rows))
        print('\n### Sheet %r, %d rows' % (title, len(rows)))
        if found is None:
            continue
        number, header, mapping = found
        print('Closest to a header row: row %d. Problem: %s' % (number, mapping.problem))
        for field, columns in mapping.columns.items():
            print('  %-20s <- %s' % (field, ', '.join('%r (column %d)' % (header[c], c + 1) for c in columns)))
        print('  missing: %s\n  unknown: %s' % (mapping.missing, mapping.unknown[:30]))
        for i, row in enumerate(rows[:number + args.rows], 1):
            print('%4d: %s' % (i, cells(row)))
    report = W.read_report(data, status['report-url'])
    print('\nLoaded %d orders. Error: %s. Dropped: %s' % (len(report.rows), report.error, report.dropped))
    for row in report.rows[:args.rows]:
        print(json.dumps(row, ensure_ascii=False, default=str))


def compare(args):
    status = find(args.report)
    url, year = quote(status['report-url']), status['report-year'] or 0
    print('Reports that share orders with %s (%s):' % (period(status), status['report-publisher']))
    for row in query('''
            select o."report-url", o."report-year", o."report-period", count(*) as shared,
                   round(sum(t.executed)) as paid_here, round(sum(o.executed)) as paid_there,
                   round(sum(t.volume)) as value_here, round(sum(o.volume)) as value_there
            from %s t join %s o using (order_id, budget_code)
            where t."report-url" = %s and o."report-url" <> %s and o."report-year"::int between %d and %d
            group by 1, 2, 3 having count(*) >= 5 order by 2, 3''' % (
                REPORTS, REPORTS, url, url, year - args.years, year + args.years)):
        print('  %-8s shared %6d | paid: here %12s, there %12s | value: here %12s, there %12s | %s' % (
            period(row), row['shared'], row['paid_here'], row['paid_there'], row['value_here'], row['value_there'],
            row['report-url']))
    print('\nThe biggest orders here, over time (period, value, paid):')
    order = None
    for row in query('''
            select o.order_id, o.budget_code, t.purpose, o."report-year", o."report-period", o.volume, o.executed,
                   o."report-url"
            from (select * from %s where "report-url" = %s order by volume desc nulls last limit 6) t
            join %s o using (order_id, budget_code) order by t.volume desc, 1, 2, 4, 5''' % (REPORTS, url, REPORTS)):
        if order != (row['order_id'], row['budget_code']):
            order = row['order_id'], row['budget_code']
            print('  %s %s %s' % (*order, (row['purpose'] or '')[:40]))
        here = '<-- this report' if row['report-url'] == status['report-url'] else ''
        print('    %-8s %14s %14s %s' % (period(row), row['volume'], row['executed'], here))


def download(args):
    status = find(args.report)
    with open(args.file, 'wb') as f:
        f.write(content(status))
    print('Saved %s\nThe url, for report_archive.py: %s' % (args.file, status['report-url']))


def sheets_of(data):
    """All the sheets. Some of the files that we don't archive are tab-separated text that is named .xls"""
    try:
        return [(title, [list(row) for row in rows]) for title, rows in W.read_sheets(data)]
    except Exception:
        return [('text', list(csv.reader(io.StringIO(data.decode('cp1255')), delimiter='\t')))]


def correct(args):
    """Changes only the header row, and never the data. It copies the values, as a workbook that is saved with openpyxl
    loses the results of its formulas."""
    status = find(args.report)
    if args.source:
        with open(args.source, 'rb') as f:
            data = f.read()
    else:
        data = content(status)
    sheets = sheets_of(data)
    rows = sheets[args.sheet - 1][1]
    number = 0 if args.no_headers else W.find_headers(iter(rows))[0]
    headers = list(rows[number - 1]) if number else []
    if args.headers_of:
        other = next(iter(W.read_sheets(content(find(args.headers_of)))))[1]
        headers = list(W.find_headers(iter(other))[1])
    if args.headers:
        headers = args.headers.split('|')
    for column in sorted(args.remove, reverse=True):
        del headers[column - 1]
    for change in args.rename:
        column, header = change.split('=', 1)
        headers[int(column) - 1] = header
    rows[max(number - 1, 0):number] = [headers]

    book = openpyxl.Workbook()
    book.remove(book.active)
    for title, sheet_rows in sheets:
        sheet = book.create_sheet(title[:31])
        for row in sheet_rows:
            sheet.append(row)
    book.save(args.file)
    with open(args.file, 'rb') as f:
        corrected = W.read_report(f.read(), status['report-url'])
    print('Saved %s. Before: %s orders. After: %d. Error: %s. Dropped: %s. Unknown headers: %s. Missing: %s' % (
        args.file, status['report-rows'] or 0, len(corrected.rows), corrected.error, dict(corrected.dropped),
        corrected.unknown, corrected.missing))
    for name, value in zip(headers, rows[max(number, 1)]):
        print('  %-45s %s' % (name, value))
    print('Check that each value fits its header, and then run: python report_archive.py %r %r' % (
        status['report-url'], args.file))


def mark(args):
    status = find(args.report)
    failed = query('select * from %s where "report-url" = %s' % (QUALITY, quote(status['report-url'])))
    tests = sorted(line.split(':')[0] for row in failed for line in row['failed-tests'].split('\n'))
    if args.verdict == V.CORRECT and not tests:
        sys.exit("It didn't fail any test")
    with open(V.FILE_NAME, encoding='utf8', newline='') as f:
        rows = [row for row in csv.DictReader(f) if row['report-url'] != status['report-url']]
    rows.append({
        'report-url': status['report-url'], 'file-hash': status['file-hash'] or '', 'verdict': args.verdict,
        'tests': ' '.join(tests) if args.verdict == V.CORRECT else '', 'period': args.period, 'reason': args.reason,
        'date': datetime.date.today().isoformat(),
    })
    with open(V.FILE_NAME, 'w', encoding='utf8', newline='') as f:
        writer = csv.DictWriter(f, V.FIELDS, lineterminator='\n')
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda row: row['report-url']))
    V.read_reviews()
    print('Marked as %s: %s' % (args.verdict, status['report-url']))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(required=True)
    command = commands.add_parser('list')
    command.add_argument('--since', type=int, default=0, help='First year')
    command.add_argument('--test')
    command.add_argument('--full', action='store_true')
    command.set_defaults(func=list_reports)
    for name, func in (('show', show), ('compare', compare), ('download', download),
                       ('correct', correct), ('mark', mark)):
        command = commands.add_parser(name)
        command.add_argument('report')
        command.set_defaults(func=func)
        if name == 'show':
            command.add_argument('--rows', type=int, default=5)
        if name == 'compare':
            command.add_argument('--years', type=int, default=1, help='How far to look, before and after')
        if name in ('download', 'correct'):
            command.add_argument('file')
        if name == 'correct':
            command.add_argument('--source', help="The file to correct, when it isn't the one in the archive")
            command.add_argument('--sheet', type=int, default=1)
            command.add_argument('--no-headers', action='store_true', help='The first row is an order')
            command.add_argument('--headers-of', help='Another report, which has the same columns')
            command.add_argument('--headers', help='Separated by |')
            command.add_argument('--remove', type=int, nargs='*', default=[], help='Headers of columns that were deleted')
            command.add_argument('--rename', nargs='*', default=[], help='3=header')
        if name == 'mark':
            command.add_argument('verdict', choices=[V.CORRECT, *V.LEFT_OUT])
            command.add_argument('reason')
            command.add_argument('--period', default='', help='The right one, when the title is wrong')
    args = parser.parse_args()
    args.func(args)


if __name__ == '__main__':
    main()
