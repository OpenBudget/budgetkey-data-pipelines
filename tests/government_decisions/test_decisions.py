import json
import sqlite3
from datetime import datetime

import pytest

from datapackage_pipelines_budgetkey.pipelines.government_decisions import all_decisions, decisions_scraper
from tests.flow_output import run_flow, table


def decision(id, **fields):
    return dict(dict(
        ItemUniqueId=id, Title='החלטה ' + id, Content='<p class="x">תוכן</p>', UrlName='url-' + id,
        DocPublishedDate='2020-01-31T10:20:30Z', DocUpdateDate='2020-02-01T00:00:00Z',
        ProcedureNumber='12א', ProcedureNumberNumeric=12, ConnectedOffices=[dict(Title='משרד'), dict(Title='אחר')],
        PmoGovernmentDesc=['הממשלה ה-37'], PolicyTypeDesc=['החלטות ממשלה'], UnitsDesc=['יחידה'],
    ), **fields)


class Response:

    def __init__(self, status_code=200, content=b'', answer=None):
        self.status_code, self.content, self.answer = status_code, content, answer

    def json(self):
        return self.answer


class Site:
    """Answers the requests for decisions, two in each page, and the requests for files. An exception in `failures` is
    raised instead of an answer"""

    def __init__(self, decisions=(), files=None, failures=()):
        self.decisions, self.files, self.failures = list(decisions), files or {}, list(failures)
        self.headers, self.pages, self.loaded = {}, [], []

    def get(self, url, timeout):
        if 'PolicyApi' not in url:
            self.loaded.append(url)
            answer = self.files.get(url, Response(404))
            if isinstance(answer, Exception):
                raise answer
            return answer
        skip = int(url.split('skip=')[1].split('&')[0])
        self.pages.append((skip, int(url.split('limit=')[1])))
        if skip and self.failures:
            failure = self.failures.pop(0)
            if isinstance(failure, Exception):
                raise failure
            return Response(answer=failure)
        return Response(answer=dict(results=self.decisions[skip:skip + 2], total=len(self.decisions)))


class Storage:

    def __init__(self, *names):
        self.files = {name: b'' for name in names}

    def exists(self, name):
        return name in self.files

    def urlfor(self, name):
        return 'https://storage/' + name

    def write(self, name, data, public_bucket, create_bucket):
        assert public_bucket and create_bucket
        self.files[name] = data
        return self.urlfor(name)


@pytest.fixture(autouse=True)
def storage(monkeypatch):
    storage = Storage('government_decisions/kept.pdf')
    monkeypatch.setattr(decisions_scraper, 'object_storage', storage)
    return storage


@pytest.fixture
def waits(monkeypatch):
    waits = []
    monkeypatch.setattr(decisions_scraper.time, 'sleep', waits.append)
    return waits


def links(content, site=None):
    return decisions_scraper.get_links(content, site or Site())


def test_links_are_copied_to_our_storage(storage):
    site = Site(files={'https://www.gov.il/BlobFolder/new.pdf': Response(content=b'the file')})
    assert links('<p><a href="/BlobFolder/new.pdf">קובץ <b>חדש</b></a></p>', site) == [
        dict(href='https://storage/government_decisions/new.pdf', title='קובץ חדש')]
    assert storage.files['government_decisions/new.pdf'] == b'the file'


def test_links_to_files_that_we_have_are_not_loaded_again():
    site = Site()
    assert links('<a href="https://x.org/kept.pdf">a</a>', site) == [
        dict(href='https://storage/government_decisions/kept.pdf', title='a')]
    assert site.loaded == []


@pytest.mark.parametrize('answer', [Response(404), Response(500), OSError('made up')])
def test_links_that_do_not_load_are_left_out(answer, storage, caplog):
    site = Site(files={'https://x.org/bad.pdf': answer})
    content = '<p><a href="https://x.org/bad.pdf">a</a><a href="https://x.org/kept.pdf">b</a></p>'
    assert [link['title'] for link in links(content, site)] == ['b']
    assert list(storage.files) == ['government_decisions/kept.pdf']
    assert 'https://x.org/bad.pdf' in caplog.text


@pytest.mark.parametrize('content', [
    '', 'text', '<a name="x">no address</a>', '<a href="mailto:a@example.org">a</a>', '<a href="#top">a</a>',
    '<a href="https://x.org/folder/">a</a>', '<a href="/a/page.html">a</a>', '<a href="/a/page.aspx">a</a>',
])
def test_what_is_not_a_link_to_a_file(content):
    site = Site()
    assert links(content, site) == []
    assert site.loaded == []


def test_a_link_that_appears_twice_is_kept_twice():
    assert len(links('<p>' + '<a href="/kept.pdf">a</a>' * 2 + '</p>')) == 2


def test_parse_decision():
    assert decisions_scraper.parse_decision(decision('1'), Site()) == dict(
        id='1', text='תוכן', linked_docs=[], title='החלטה 1', url_id='url-1', score=1,
        doc_published_date='2020-01-31T10:20:30Z', publish_date='2020-01-31T10:20:30Z',
        doc_update_date='2020-02-01T00:00:00Z', update_date='2020-02-01T00:00:00Z',
        office='משרד', government='הממשלה ה-37', policy_type='החלטות ממשלה', unit='יחידה',
        procedure_number=12, procedure_number_str='12א')


def test_parse_decision_missing_values():
    empty = decisions_scraper.parse_decision(decision(
        '1', Content='', ConnectedOffices=[], PmoGovernmentDesc=None, PolicyTypeDesc=None, UnitsDesc=[],
        ProcedureNumberNumeric=None), Site())
    assert empty['text'] == '' and empty['linked_docs'] == []
    assert empty['office'] == '' and empty['policy_type'] == ''
    assert empty['government'] is None and empty['unit'] is None and empty['procedure_number'] is None


def test_the_year_1_is_not_a_date():
    row = decisions_scraper.parse_decision(decision('1', DocPublishedDate='0001-01-01T00:00:00Z'), Site())
    assert (row['publish_date'], row['doc_published_date'], row['update_date']) == (None, None, '2020-02-01T00:00:00Z')


def test_parse_decision_codes_when_there_are_no_descriptions():
    row = decisions_scraper.parse_decision(decision(
        '1', PmoGovernmentDesc=[], PmoGovernment=['37'], UnitsDesc=None, Units=['5']), Site())
    assert (row['government'], row['unit']) == ('37', '5')


@pytest.mark.parametrize('number,expected', [(0, None), (1, 1), (2 ** 32 - 1, 2 ** 32 - 1), (2 ** 32, None)])
def test_parse_decision_numbers_that_are_too_large(number, expected):
    row = decisions_scraper.parse_decision(decision('1', ProcedureNumberNumeric=number), Site())
    assert row['procedure_number'] == expected


def ids(site):
    return [row['id'] for row in decisions_scraper.get_decisions(site)]


def test_all_the_pages_are_read():
    site = Site(map(decision, 'abcde'))
    assert ids(site) == list('abcde')
    assert site.pages == [(0, 50), (2, 52), (4, 54)]


def test_decisions_that_repeat_are_dropped():
    site = Site([decision('a'), decision('b'), decision('b', Title='again'), decision('c')])
    assert ids(site) == ['a', 'b', 'c']


def test_it_goes_on_after_a_page_with_nothing_new():
    """The real list has such pages in the middle, and the scraper used to stop there"""
    site = Site(map(decision, 'abab' + 'cd'))
    assert ids(site) == list('abcd')
    assert [skip for skip, _ in site.pages] == [0, 2, 4]


@pytest.mark.parametrize('failure', [
    OSError('made up'), {'error': 'x'}, {'results': None, 'total': 4}, {'results': [], 'total': 4}])
def test_a_page_that_fails_is_loaded_again(failure, waits):
    site = Site(map(decision, 'abcd'), failures=[failure] * 4)
    assert ids(site) == list('abcd')
    assert waits == [60] * 4
    assert site.pages == [(0, 50)] + [(2, 52)] * 5


def test_it_gives_up_on_a_page_that_always_fails(waits):
    with pytest.raises(RuntimeError, match='5 times to load the decisions from place 2'):
        ids(Site(map(decision, 'abcd'), failures=[OSError('made up')] * 5))
    assert waits == [60] * 5


def test_the_list_may_get_shorter_while_it_is_read():
    assert ids(Site(map(decision, 'abcd'), failures=[dict(results=[], total=2)])) == ['a', 'b']


def test_a_site_without_decisions_is_an_error():
    """Otherwise the file would be emptied"""
    with pytest.raises(AssertionError, match='no decisions'):
        ids(Site())


@pytest.fixture
def scrape(monkeypatch, tmp_path, storage):
    """Runs the scraper's whole flow on the given decisions. Runs of the same test share the folder and the database"""
    def run(*decisions):
        site = Site(decisions)
        with monkeypatch.context() as patch:
            patch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s' % (tmp_path / 'db.sqlite'))
            patch.setattr(decisions_scraper, 'OUTPUT', str(tmp_path / 'scraper'))
            patch.setattr(decisions_scraper, 'object_storage', storage)
            patch.setattr(decisions_scraper.requests, 'Session', lambda: site)
            output = run_flow(decisions_scraper.flow(), tmp_path / 'scraper', patch)
        assert site.headers == {'User-Agent': 'kz-data-reader'}
        return output
    return run


def test_scraper_flow(scrape, tmp_path):
    output = scrape(decision('a', Title='  רווחים  ', Content='<p><a href="/kept.pdf">קובץ</a></p>'), decision('b', DocUpdateDate=None))
    assert {k: output.package[k] for k in ('name', 'title', 'homepage')} == dict(
        name='government_decisions', title='Government Decisions Scraper', homepage='https://www.gov.il/he/Departments/policies')
    assert (output.resource['name'], output.resource['path']) == ('gov_decisions', 'data/government_decisions.csv')
    assert 'dpp:streaming' not in output.resource
    schema = output.resource['schema']
    assert schema['primaryKey'] == ['id']
    assert [f['name'] for f in schema['fields']] == [
        'text', 'linked_docs', 'doc_published_date', 'doc_update_date', 'id', 'office', 'government', 'policy_type',
        'procedure_number', 'procedure_number_str', 'publish_date', 'title', 'unit', 'update_date', 'url_id', 'score']
    assert {f['name']: {k: v for k, v in f.items() if k.startswith('es:')} for f in schema['fields'] if f['name'] in
            ('text', 'linked_docs', 'id', 'government', 'title', 'score')} == {
        'text': {'es:hebrew': True}, 'linked_docs': {'es:itemType': 'object', 'es:index': False}, 'id': {'es:index': False},
        'government': {'es:keyword': True}, 'title': {'es:title': True}, 'score': {'es:score-column': True}}
    a, b = output.rows
    assert (a['title'], a['doc_published_date'], a['procedure_number'], a['score']) == ('רווחים', '2020-01-31T10:20:30', '12', '1')
    assert json.loads(a['linked_docs']) == [dict(href='https://storage/government_decisions/kept.pdf', title='קובץ')]
    assert (b['id'], b['update_date']) == ('b', '')
    rows, key = table(tmp_path / 'db.sqlite', 'government_decisions')
    assert key == ['id']
    assert [(row['id'], row['title']) for row in rows] == [('a', 'רווחים'), ('b', 'החלטה b')]
    assert output.written == ['file', 'table']


def test_a_second_scrape_updates_the_table_and_keeps_what_the_site_removed(scrape, tmp_path):
    scrape(decision('removed'), decision('changed'))
    output = scrape(decision('changed', Title='כותרת חדשה'), decision('added'))
    assert [row['id'] for row in output.rows] == ['changed', 'added']
    rows, _ = table(tmp_path / 'db.sqlite', 'government_decisions')
    assert sorted((row['id'], row['title']) for row in rows) == [
        ('added', 'החלטה added'), ('changed', 'כותרת חדשה'), ('removed', 'החלטה removed')]


def test_a_scrape_that_fails_keeps_the_previous_file_and_table(scrape, tmp_path):
    scrape(decision('a'))
    before = (tmp_path / 'scraper/data/government_decisions.csv').read_bytes()
    with pytest.raises(Exception):
        scrape(decision('b'), decision('c', DocUpdateDate='not a date'))
    assert (tmp_path / 'scraper/data/government_decisions.csv').read_bytes() == before
    assert [row['id'] for row in table(tmp_path / 'db.sqlite', 'government_decisions')[0]] == ['a']


def test_all_decisions_flow(scrape, monkeypatch, tmp_path):
    scrape(decision('removed', Content='<a href="/kept.pdf">קובץ</a>'), decision('b', UnitsDesc=None))
    scraped = scrape(decision('b', UnitsDesc=None), decision('c'))
    # SQLite gives dates as text, and Postgres as dates
    sqlite3.register_converter('DATETIME', lambda value: datetime.fromisoformat(value.decode()))
    monkeypatch.setenv('DPP_DB_ENGINE', 'sqlite:///%s?detect_types=%d' % (tmp_path / 'db.sqlite', sqlite3.PARSE_DECLTYPES))
    monkeypatch.setattr(all_decisions, 'SCRAPER', str(tmp_path / 'scraper/datapackage.json'))
    monkeypatch.setattr(all_decisions, 'OUTPUT', str(tmp_path / 'all'))
    output = run_flow(all_decisions.flow(), tmp_path / 'all', monkeypatch)
    assert {k: output.package[k] for k in ('name', 'title', 'homepage')} == dict(
        name='government_decisions', title='Government Decisions', homepage='https://www.gov.il/he/Departments/policies')
    assert (output.resource['name'], output.resource['path']) == ('gov_decisions', 'data/government_decisions.csv')
    assert output.resource['schema'] == scraped.resource['schema']
    assert output.written == ['file']
    rows = {row['id']: row for row in output.rows}
    assert sorted(rows) == ['b', 'c', 'removed']
    assert json.loads(rows['removed']['linked_docs'])[0]['title'] == 'קובץ'
    assert float(rows['b'].pop('score')) == 1     # SQLite gives 1.0
    assert rows['b'].items() <= scraped.rows[0].items() and len(rows['b']) == 15
    assert rows['b']['unit'] == '' and rows['b']['doc_published_date'] == '2020-01-31T10:20:30'
