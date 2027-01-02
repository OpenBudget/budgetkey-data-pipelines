import io
import stat
import tarfile
import zipfile

import pytest

from datapackage_pipelines_budgetkey.pipelines.budget.national.changes import past_years
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.explanations import change_explanations
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.explanations.change_explanations import (
    document_text, documents, download, explanation)
from tests.budget.budget_changes_helpers import read_package, run_flow
from tests.budget.test_budget_changes_past_years import Storage

DOCX = ('<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>%s</w:body>'
        '</w:document>')
LETTER = 'לכבוד\nהנדון: העברה\n\n  הסבר  \nבכבוד רב\nחתימה'


def docx(text):
    out = io.BytesIO()
    with zipfile.ZipFile(out, 'w') as z:
        z.writestr('word/document.xml', DOCX % ''.join('<w:p><w:r><w:t xml:space="preserve">%s</w:t></w:r></w:p>' % line
                                                       for line in text.split('\n')))
    return out.getvalue()


def doc(text):
    """What the fake antiword reads"""
    return b'DOC ' + text.encode('utf-8') + b'\xff'


def zip_of(files):
    out = io.BytesIO()
    with zipfile.ZipFile(out, 'w') as z:
        for name, content in files.items():
            z.writestr(name, content)
    return out.getvalue()


def tar_of(files):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode='w:gz') as t:
        folder = tarfile.TarInfo('folder')
        folder.type = tarfile.DIRTYPE
        t.addfile(folder)
        for name, content in files.items():
            member = tarfile.TarInfo('folder/' + name)
            member.size = len(content)
            t.addfile(member, io.BytesIO(content))
    return out.getvalue()


@pytest.fixture(autouse=True)
def antiword(tmp_path, monkeypatch):
    script = tmp_path / 'antiword'
    script.write_text('#!/bin/sh\n[ "$(head -c 4 "$1")" = "DOC " ] || exit 1\ntail -c +5 "$1"\n')
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setattr(change_explanations, 'ANTIWORD', str(script))


@pytest.mark.parametrize('text,expected', [
    (LETTER, 'הנדון: העברה\n  הסבר'),
    ('הנדון: א\nב\nבברכה, מישהו', 'הנדון: א\nב'),
    ('הנדון: א\n \n\nב', 'הנדון: א\nב'),
    ('מכתב בלי נושא', ''),
    ('בברכה\nהנדון: א', 'הנדון: א'),
    ('', ''),
])
def test_explanation_is_from_the_subject_to_the_closing_words(text, expected):
    assert explanation(text) == expected


@pytest.mark.parametrize('name,content', [
    ('2026_20_001.docx', docx('טקסט')),
    ('2026_20_001.doc', doc('טקסט')),
    ('2026_20_001.docx', doc('טקסט')),      # With the wrong extension
    ('2026_20_001.doc', docx('טקסט')),
])
def test_both_formats_are_read_whatever_the_extension_is(name, content):
    assert document_text(name, content) == 'טקסט'


def test_a_doc_with_another_document_inside():
    # A .doc may end with an embedded .docx, which is also a valid zip file by itself
    content = doc('טקסט') + docx('מסמך מצורף')
    assert document_text('2026_20_001.doc', content).startswith('טקסט')


def test_a_document_that_cannot_be_read(caplog):
    assert document_text('2026_20_001.pdf', b'%PDF') == ''
    assert 'Failed to parse 2026_20_001.pdf' in caplog.text


def test_documents_of_both_kinds_of_archives():
    files = {'b.doc': b'1', 'a.docx': b'2'}
    assert list(documents('http://x/all.tar.gz', tar_of(files))) == list(files.items())
    assert list(documents('http://x/2026.zip', zip_of({'folder/b.doc': b'1', 'a.docx': b'2'}))) == list(files.items())


# Downloads

class Response:
    def __init__(self, content, status_code=200):
        self.content = content
        self.status_code = status_code


class Chrome:
    """Each of the results is a content to download, or None for a failure"""
    def __init__(self, folder, *results):
        self.file, self.results = folder / 'downloaded_file', list(results)
        self.calls, self.closed = [], False

    def download(self, url, use_curl=False):
        self.calls.append((url, use_curl))
        content = self.results.pop(0)
        if content is None:
            raise AssertionError('no file')
        self.file.write_bytes(content)
        return str(self.file)

    def teardown(self):
        self.closed = True


def test_download_without_chrome(monkeypatch):
    monkeypatch.setattr(change_explanations.requests, 'get', lambda url, **_: Response(b'content of ' + url.encode()))
    monkeypatch.setattr(change_explanations, 'google_chrome_driver', None)
    assert download('http://x/1.zip') == b'content of http://x/1.zip'


@pytest.mark.parametrize('response', [Response(b'zip', 403), Response(b'<HTML>Just a moment...</HTML>')])
@pytest.mark.parametrize('results,calls', [
    ([b'zip'], [('http://x/1.zip', False)]),
    ([None, b'zip'], [('http://x/1.zip', False), ('http://x/1.zip', True)]),
])
def test_download_with_chrome_when_blocked(tmp_path, monkeypatch, response, results, calls):
    chrome = Chrome(tmp_path, *results)
    monkeypatch.setattr(change_explanations.requests, 'get', lambda url, **_: response)
    monkeypatch.setattr(change_explanations, 'google_chrome_driver', lambda: chrome)
    assert download('http://x/1.zip') == b'zip'
    assert (chrome.calls, chrome.closed, chrome.file.exists()) == (calls, True, False)


def test_chrome_is_closed_when_nothing_works(tmp_path, monkeypatch):
    chrome = Chrome(tmp_path, None, None)
    monkeypatch.setattr(change_explanations.requests, 'get', lambda url, **_: Response(b'', 500))
    monkeypatch.setattr(change_explanations, 'google_chrome_driver', lambda: chrome)
    with pytest.raises(AssertionError, match='no file'):
        download('http://x/1.zip')
    assert chrome.closed


# The whole flow

def test_flow_of_all_the_archives(tmp_path, monkeypatch):
    """A January: gov.il has the first file of 2027, and 2026 is in our bucket"""
    def letter(text):
        return 'הנדון: %s\nבברכה' % text
    current = zip_of({'2027_20_001.docx': docx(letter('2027'))})
    files = {
        'https://bucket/old.tar.gz': tar_of({'2005_04_012.doc': doc(letter('"2005", ועוד')), '2005_04_013.doc': b'?'}),
        'https://bucket/2017.zip': zip_of({'2017_20_001.docx': docx(letter('2017\nשורה'))}),
        'https://gov.il/approv_explain_1.zip': current,
        'https://gov.il/vaada_explain_1.zip': zip_of({'2027_20_002.docx': docx(letter('pending'))}),
    }
    prefix = 'yearly-budgets/BudgetChanges_past_approv_explain_'
    storage = Storage({prefix + '2026.zip': zip_of({'2026_20_001.docx': docx(letter('2026'))})})

    monkeypatch.setattr(past_years, 'object_storage', storage)
    monkeypatch.setattr(change_explanations, 'PAST_YEARS', 'https://bucket/')
    monkeypatch.setattr(change_explanations, 'FILES', ['old.tar.gz', '2017.zip'])
    monkeypatch.setattr(change_explanations, 'OUTPUT', str(tmp_path / 'out'))
    monkeypatch.setattr(change_explanations, 'download', files.__getitem__)
    monkeypatch.setattr(change_explanations, 'get_current_year_urls', lambda: dict(
        approv_explain='https://gov.il/approv_explain_1.zip', vaada_explain='https://gov.il/vaada_explain_1.zip'))
    run_flow(change_explanations)
    package, resource, rows = read_package(tmp_path / 'out')

    assert (package['name'], package['revision']) == ('change-explanations', '2026-08-02')
    assert (resource['name'], resource['path']) == ('explanations', 'data/explanations.csv')
    assert resource['schema']['fields'] == [
        dict(name='year', type='integer'), dict(name='leading_item', type='integer'),
        dict(name='req_code', type='integer'), {'name': 'explanation', 'type': 'string', 'es:hebrew': True}]
    assert [tuple(row.values()) for row in rows] == [
        ('2005', '4', '12', 'הנדון: "2005", ועוד'),
        ('2005', '4', '13', ''),
        ('2017', '20', '1', 'הנדון: 2017\nשורה'),
        ('2026', '20', '1', 'הנדון: 2026'),
        ('2027', '20', '1', 'הנדון: 2027'),
        ('2027', '20', '2', 'הנדון: pending'),
    ]
    assert storage[prefix + '2027.zip'] == current
