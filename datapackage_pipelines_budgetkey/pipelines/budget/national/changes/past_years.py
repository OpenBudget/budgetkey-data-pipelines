"""Our copies of gov.il's files of approved budget changes, one file for each year.

gov.il has only the current year, in files that don't have the year in their address, and one day in January they are
replaced with those of the new year. So each run saves a copy of the current files in the bucket, by the year that's
written in them, and from then on that year is loaded from our copy.
"""
import csv
import io
import logging
import re
import zipfile

from datapackage_pipelines_budgetkey.common.object_storage import object_storage

FILES = {
    'approv_data': ('yearly-budgets/BudgetChanges_past_approv_data_', '.csv', 'text/csv'),
    'approv_explain': ('yearly-budgets/BudgetChanges_past_approv_explain_', '.zip', 'application/zip'),
}

# The files of the years before it are listed in national_budget_changes.py and in change_explanations.py
FIRST_YEAR = 2026


def years_in(key, content):
    """The year of each row in a data file, or of each document in an archive of explanations"""
    if key == 'approv_data':
        rows = csv.reader(io.StringIO(content.decode('windows-1255', errors='replace'), newline=''))
        cells = [row[0].strip() for row in rows if row]
        assert 'שנה' in cells, 'Not a file of budget changes: %r' % content[:200]
        cells = cells[cells.index('שנה') + 1:]
    else:
        names = zipfile.ZipFile(io.BytesIO(content)).namelist()
        cells = [name.split('/')[-1].split('_')[0] for name in names if not name.endswith('/')]
    return [int(cell.strip('="')) for cell in cells if cell]    # In the data it's written as ="2026"


def save_copy(key, content):
    """Saves the current file as the copy of its year, and returns the year. None if there's nothing in it yet"""
    years = years_in(key, content)
    if not years:
        logging.warning('No changes in the current %s', key)
        return None
    year = years[0]
    assert set(years) == {year}, 'More than one year in %s: %r' % (key, sorted(set(years)))
    assert year >= FIRST_YEAR, 'The current %s is of %d' % (key, year)

    prefix, suffix, content_type = FILES[key]
    name = '%s%d%s' % (prefix, year, suffix)
    saved = object_storage.read(name) if object_storage.exists(name) else None
    if saved == content:
        logging.info('%s is up to date', name)
    elif saved is not None and len(years_in(key, saved)) > len(years):
        # Approved changes are only added during the year
        logging.error('Not replacing %s, which has %d items, with a file that has %d',
                      name, len(years_in(key, saved)), len(years))
    else:
        object_storage.write(name, data=content, create_bucket=False, content_type=content_type)
        logging.info('Saved %s: %d items', name, len(years))
    return year


def with_past_years(key, content):
    """Saves a copy of the current file, and returns [(year, content)] of the past years (from FIRST_YEAR) and of it"""
    current = save_copy(key, content)
    prefix, suffix, _ = FILES[key]
    saved = sorted(int(name[len(prefix):-len(suffix)]) for name in object_storage.list('yearly-budgets/')
                   if re.fullmatch(re.escape(prefix) + r'\d{4}' + re.escape(suffix), name))
    past = [year for year in saved if year >= FIRST_YEAR and (current is None or year < current)]
    expected = list(range(FIRST_YEAR, current or max(past, default=FIRST_YEAR - 1) + 1))
    assert past == expected, 'Missing copies of %s: have %r, expected %r' % (key, past, expected)
    result = [(year, object_storage.read('%s%d%s' % (prefix, year, suffix))) for year in past]
    return result + ([(current, content)] if current else [])
