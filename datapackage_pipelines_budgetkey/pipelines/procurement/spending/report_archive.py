"""Our copy of the contract report files, in the object store.

A file is downloaded from gov.il once, and from then on it's always read from the archive. So a faulty file is fixed in
place: replace the copy in the archive, and the next run loads it. To do that, keeping the original on the side:

    python report_archive.py <report url> <corrected file>

Some of the older reports were published on foi.gov.il, which is gone, or were removed from gov.il since. We have no
file for them, only the rows that we once loaded. These are kept here as well, as a gzipped CSV for each report, and
are loaded from here like the files are.
"""
import csv
import datetime
import gzip
import hashlib
import io
import logging
import os
import re
import sys
import time
import urllib.parse
from decimal import Decimal

import requests

from datapackage_pipelines_budgetkey.common.object_storage import object_storage
from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_reviews import file_hash
from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_workbook import is_workbook, read_report

ARCHIVE = 'spending-reports/files/'
ORIGINALS = 'spending-reports/originals/'
ROWS = 'spending-reports/rows/'

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:153.0) Gecko/20100101 Firefox/153.0',
}
ATTEMPTS = 3
# When this many downloads in a row fail it's the site and not the files, so leave the rest to the next run
MAX_FAILURES = 20


def file_name(url):
    """Names a file by its url alone: titles, periods and dates are not unique, and may be corrected later on"""
    parts = urllib.parse.unquote(url).split('/')
    item = parts[-3] if 'dynamiccollectorresultitem' in parts else parts[2]
    name, ext = os.path.splitext(parts[-1])
    item, name = (re.sub(r'[^\w.()-]+', '_', re.sub('[\u200b-\u200f\u202a-\u202e]', '', x)) for x in (item, name))
    return '%s/%s-%s%s' % (item, name, hashlib.md5(url.encode('utf8')).hexdigest()[:4], ext.lower())


def download(url):
    """Returns (content, error)"""
    error = None
    for attempt in range(ATTEMPTS):
        if attempt:
            time.sleep(5 * attempt)
        try:
            response = requests.get(urllib.parse.quote(urllib.parse.unquote(url), safe=':/()'),
                                    headers=HEADERS, timeout=90)
            if response.status_code == 404:
                return None, 'Not found on the site'
            response.raise_for_status()
            if is_workbook(response.content):
                return response.content, None
            error = 'Not a workbook: %r' % response.content[:40]
        except requests.RequestException as e:
            error = 'Failed to download: %s' % type(e).__name__
    return None, error


def archive_reports(urls, delay=0.5):
    """Downloads the reports that we don't have yet. Returns {url: why it couldn't be downloaded}"""
    archived = object_storage.list(ARCHIVE)
    missing = [url for url in urls if ARCHIVE + file_name(url) not in archived]
    logging.info('%d reports are listed, %d of them are new', len(urls), len(missing))
    errors = {}
    failures = 0
    for i, url in enumerate(missing):
        if failures >= MAX_FAILURES:
            errors[url] = 'Not downloaded, as the site is not available'
            continue
        content, error = download(url)
        if error is None:
            object_storage.write(ARCHIVE + file_name(url), data=content, create_bucket=False)
            failures = 0
        else:
            logging.warning('%s: %s', error, url)
            errors[url] = error
            if not error.startswith('Not'):
                failures += 1
        if i % 100 == 99:
            logging.info('Downloaded %d of %d', i + 1, len(missing))
        time.sleep(delay)
    return errors


def read(url):
    return object_storage.read(ARCHIVE + file_name(url))


def url_in_archive(url):
    return object_storage.urlfor(ARCHIVE + urllib.parse.quote(file_name(url)))


def to_csv(rows, fields):
    out = io.StringIO()
    writer = csv.DictWriter(out, fields, extrasaction='ignore')
    writer.writeheader()
    writer.writerows(rows)
    return gzip.compress(out.getvalue().encode('utf8'), mtime=0)


PARSERS = {
    'number': Decimal,
    'date': datetime.date.fromisoformat,
    'boolean': 'True'.__eq__,
    'string': str,
}


def from_csv(content, types):
    """`types` are the types of the fields, by name. Empty values are None."""
    for row in csv.DictReader(io.StringIO(gzip.decompress(content).decode('utf8'), newline='')):
        yield {name: PARSERS[type](row[name]) if row.get(name) else None for name, type in types.items()}


def archive_rows(url, rows, types):
    """Keeps the rows of a report that we have no file of, and checks that they can be read back"""
    content = to_csv(rows, list(types))
    saved = list(from_csv(content, types))
    assert saved == [{name: None if row[name] == '' else row[name] for name in types} for row in rows], url
    object_storage.write(ROWS + file_name(url) + '.csv.gz', data=content, create_bucket=False)


def urls_without_rows(urls):
    archived = object_storage.list(ROWS)
    return [url for url in urls if ROWS + file_name(url) + '.csv.gz' not in archived]


def read_archived_rows(types):
    """Yields (name, hash of the file, rows) for each of the reports that we only have the rows of"""
    for name in sorted(object_storage.list(ROWS)):
        content = object_storage.read(name)
        yield name, file_hash(content), list(from_csv(content, types))


def replace(url, content):
    """Replaces the archived copy of a report, after checking that the new one can be loaded"""
    name = file_name(url)
    report = read_report(content, url)
    assert report.error is None, report.error
    if not object_storage.exists(ORIGINALS + name):
        original = object_storage.read(ARCHIVE + name) if object_storage.exists(ARCHIVE + name) else download(url)[0]
        if original:
            object_storage.write(ORIGINALS + name, data=original, create_bucket=False)
    object_storage.write(ARCHIVE + name, data=content, create_bucket=False)
    return report


if __name__ == '__main__':
    _, report_url, corrected_file = sys.argv
    with open(corrected_file, 'rb') as f:
        new_report = replace(report_url, f.read())
    print('Replaced %s: %d rows, dropped %r' % (url_in_archive(report_url), len(new_report.rows), new_report.dropped))
