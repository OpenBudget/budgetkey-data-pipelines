"""What we found when we checked, one by one, the reports that failed the quality tests: report_reviews.csv.

A review is about the content of the file and not only about its URL. When the file is replaced it's void, and the new
one is tested like any other.
"""
import collections
import csv
import hashlib
import os

FILE_NAME = os.path.join(os.path.dirname(__file__), 'report_reviews.csv')
FIELDS = ['report-url', 'file-hash', 'verdict', 'tests', 'period', 'reason', 'date']

# The report is right as it is. The tests that it failed when it was checked are ignored, and any other one is not.
CORRECT = 'correct'
# When the title of a correct report has the wrong period, `period` has the right one, like "2017/3". Then the report
# is tested as a report of that period.

# These are not loaded, and are not tested
LEFT_OUT = {
    'not-contracts': "It's another kind of report",
    'bad-copy': 'Another report has the same orders with the right details',
    'unusable': "It can't be read or corrected, and there's no better file",
}

Review = collections.namedtuple('Review', ['verdict', 'tests', 'reason', 'period'])


def file_hash(content):
    return hashlib.sha256(content).hexdigest()[:16]


def read_reviews(file_name=FILE_NAME):
    """Returns {(url, hash): Review}. The hash is empty for reports that we have no file of."""
    reviews = {}
    with open(file_name, encoding='utf8', newline='') as f:
        for row in csv.DictReader(f):
            assert row['verdict'] == CORRECT or row['verdict'] in LEFT_OUT, 'Unknown verdict: %r' % row
            assert row['reason'], 'A review without a reason: %r' % row
            period = tuple(map(int, row['period'].split('/'))) if row['period'] else None
            assert period is None or (row['verdict'] == CORRECT and len(period) == 2), 'A bad period: %r' % row
            reviews[row['report-url'], row['file-hash']] = Review(
                row['verdict'], set(row['tests'].split()), row['reason'], period)
    return reviews


def left_out(reviews, url, hash):
    """Why a report should not be loaded, or None"""
    review = reviews.get((url, hash or ''))
    if review is not None and review.verdict in LEFT_OUT:
        return '%s: %s' % (review.verdict, review.reason)


def corrected_period(reviews, url, hash):
    """The (year, quarter) of a report, when its title is wrong. None if it isn't."""
    review = reviews.get((url, hash or ''))
    return review and review.period
