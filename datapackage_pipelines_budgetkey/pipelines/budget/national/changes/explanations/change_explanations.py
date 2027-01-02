"""The explanatory notes of the budget changes, from gov.il's archives of Word documents"""
import io
import itertools
import logging
import os
import subprocess
import tarfile
import tempfile
import zipfile

import dataflows as DF
import docx2txt
import requests

from datapackage_pipelines_budgetkey.common.google_chrome import google_chrome_driver
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.current_year_urls import get_current_year_urls
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.past_years import with_past_years

PAST_YEARS = 'https://budgetkey-files.ams3.cdn.digitaloceanspaces.com/yearly-budgets/'
OUTPUT = '/var/datapackages/budget/national/changes/explanations'

# We have no file of 2020. There's no need to add years here: the current year, and the years since 2026 that gov.il
# doesn't have any more, are found in each run (see past_years.py)
FILES = ['explanations.tar.gz'] + ['BudgetChanges_past_approv_explain_%d.zip' % year
                                   for year in (2017, 2018, 2019, 2021, 2022, 2023, 2024, 2025)]
APPROVED, PENDING = 'approv_explain', 'vaada_explain'     # The keys of current_year_urls

HEADERS = {'User-Agent': 'kz-data-reader'}
ANTIWORD = '/usr/bin/antiword'

RESOURCE = {
    'name': 'explanations',
    'path': 'data/explanations.csv',
    'schema': {
        'fields': [
            {'name': 'year', 'type': 'integer'},
            {'name': 'leading_item', 'type': 'integer'},
            {'name': 'req_code', 'type': 'integer'},
            {'name': 'explanation', 'type': 'string', 'es:hebrew': True},
        ]
    }
}


def download(url):
    logging.info('Connecting to %r', url)
    try:
        response = requests.get(url, timeout=300, headers=HEADERS)
        assert response.status_code < 400, response.status_code
        assert b'<html' not in response.content.lower(), 'Got a page and not a file'
        return response.content
    except Exception as e:
        logging.warning('Failed to download %r using requests (%s), trying with google chrome', url, e)
        return download_with_chrome(url)


def download_with_chrome(url):
    chrome = google_chrome_driver()
    try:
        try:
            path = chrome.download(url)
        except Exception:
            path = chrome.download(url, use_curl=True)
    finally:
        chrome.teardown()
    with open(path, 'rb') as f:
        content = f.read()
    os.unlink(path)
    return content


def archives():
    """The url and the content of each archive"""
    urls = get_current_year_urls()
    for file in FILES:
        yield PAST_YEARS + file, download(PAST_YEARS + file)
    for _, content in with_past_years(APPROVED, download(urls[APPROVED])):
        yield urls[APPROVED], content
    yield urls[PENDING], download(urls[PENDING])


def documents(url, content):
    """The name and the content of each document in an archive"""
    if '.tar.gz' in url:
        with tarfile.open(fileobj=io.BytesIO(content), mode='r|gz') as archive:
            for member in archive:
                if member.isfile():
                    yield os.path.basename(member.name), archive.extractfile(member).read()
    else:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            for member in archive.filelist:
                yield os.path.basename(member.filename), archive.read(member)


def doc_text(path):
    return subprocess.run([ANTIWORD, path], check=True, capture_output=True).stdout.decode('utf-8', errors='ignore')


def document_text(name, content):
    """The text of a Word document, or an empty text if it can't be read. Some have the wrong extension"""
    with tempfile.NamedTemporaryFile(suffix=name) as f:
        f.write(content)
        f.flush()
        errors = []
        for parser in (docx2txt.process, doc_text) if name.endswith('.docx') else (doc_text, docx2txt.process):
            try:
                return parser(f.name)
            except Exception as e:
                errors.append(e)
    logging.error('Failed to parse %s: %r', name, errors)
    return ''


def explanation(text):
    """What's between the subject of the letter and its closing words"""
    lines = (line for line in text.split('\n') if line.strip())
    lines = itertools.dropwhile(lambda line: 'הנדון' not in line, lines)
    lines = itertools.takewhile(lambda line: 'בברכה' not in line and 'בכבוד רב' not in line, lines)
    return '\n'.join(lines).strip()


def explanations():
    for url, content in archives():
        for name, document in documents(url, content):
            # The name of a document is, for example, 2026_31_208.docx
            year, leading_item, req_code = map(int, name.split('.')[0].split('_'))
            yield dict(year=year, leading_item=leading_item, req_code=req_code,
                       explanation=explanation(document_text(name, document)))


def flow(*_):
    return DF.Flow(
        DF.load((dict(resources=[RESOURCE]), [explanations()])),
        DF.update_package(name='change-explanations', revision='2026-08-02'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
