"""The whole load, offline: a local directory as the object store, sqlite as the DB and a fake gov.il"""
import datetime

import dataflows as DF
import pytest
from sqlalchemy import create_engine, text

from datapackage_pipelines_budgetkey.common.object_storage import ObjectStorage
from datapackage_pipelines_budgetkey.pipelines.procurement.spending import load_reports as L
from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_archive as A
from datapackage_pipelines_budgetkey.pipelines.procurement.spending import report_reviews as V

from .test_report_workbook import NEW, OLD, sheet, workbook

BASE = 'https://www.gov.il/BlobFolder/dynamiccollectorresultitem/'
FIRST, SECOND, GONE = BASE + 'a/he/report 1.xlsx', BASE + 'b/he/report.xlsx', BASE + 'c/he/gone.xlsx'
FOI = 'https://foi.gov.il/sites/default/files/2015_0.xlsx'
PARAMETERS = {'resource': 'reports', 'table': 'reports', 'status-resource': 'status', 'status-table': 'status'}


def listed(url, year=2024, period=1):
    return {'report-url': url, 'report-title': 'דוח', 'report-publisher': 'משרד', 'report-subunit': None,
            'report-date': datetime.date(year, 6, 1), 'report-year': year, 'report-period': period}


def db_row(url, order_id):
    row = dict.fromkeys(L.ROW_TYPES)
    row.update({'report-url': url, 'report-title': 'דוח 2015', 'report-date': '2016-01-05', 'report-year': '2015',
                'order_id': order_id, 'budget_code': '0020670142', 'volume': 10.5, 'executed': 3,
                'sensitive_order': True, 'order_date': datetime.date(2015, 1, 1), 'purpose': 'שורה, "ציטוט"\nועוד'})
    return row


class Env:
    def __init__(self, path):
        self.storage = ObjectStorage()
        self.storage.s3 = False
        self.storage.base_path = str(path / 'files') + '/'
        self.storage.urlfor = lambda name: name
        self.db = 'sqlite:///%s' % (path / 'db.sqlite')
        self.engine = create_engine(self.db)
        self.site = {FIRST: workbook(sheet(OLD)), SECOND: workbook(sheet(NEW))}
        self.downloaded = []

    def download(self, url):
        self.downloaded.append(url)
        return (self.site[url], None) if url in self.site else (None, 'Not found on the site')

    def fill_table(self, rows):
        DF.Flow(
            rows, DF.update_resource(-1, name='reports', path='reports.csv'),
            DF.update_schema('reports', **L.ROWS_SCHEMA),
            DF.dump_to_sql({'reports': {'resource-name': 'reports'}}, engine=self.db),
        ).process()

    def run(self, reports):
        DF.Flow(iter(reports), L.flow(dict(PARAMETERS, reports=None))).process()

    def query(self, sql):
        with self.engine.connect() as conn:
            return [tuple(row) for row in conn.execute(text(sql))]

    def orders(self):
        return self.query('select "report-url", order_id from reports order by 1, 2')


@pytest.fixture
def env(tmp_path, monkeypatch):
    env = Env(tmp_path)
    monkeypatch.setattr(A, 'object_storage', env.storage)
    monkeypatch.setattr(A, 'download', env.download)
    monkeypatch.setattr(A.time, 'sleep', lambda _: None)
    monkeypatch.setattr(L.DF, 'load', lambda *_, **__: None)
    monkeypatch.setenv('DPP_DB_ENGINE', env.db)
    return env


def test_load(env):
    env.run([listed(FIRST), listed(SECOND, period=2), listed(GONE), listed(FIRST)])
    assert env.orders() == [(FIRST, '4501054924'), (SECOND, '4501525296')]
    assert env.query('select "report-url", "load-error", "report-rows", "report-executed-rows" from status order by 1'
                     ) == [(FIRST, None, 1, 1), (SECOND, None, 1, 1), (GONE, 'Not found on the site', None, None)]
    assert env.query('select "report-year", "report-period" from reports where order_id = \'4501525296\''
                     ) == [('2024', '2')]


def test_files_are_downloaded_once_and_can_be_fixed_in_place(env):
    env.site[FIRST] = workbook([list(OLD.values())])                # No headers
    env.run([listed(FIRST), listed(SECOND)])
    assert env.orders() == [(SECOND, '4501525296')]
    A.replace(FIRST, workbook(sheet(OLD)))
    assert len(env.storage.list(A.ORIGINALS)) == 1
    env.run([listed(FIRST), listed(SECOND)])
    assert env.orders() == [(FIRST, '4501054924'), (SECOND, '4501525296')]
    assert env.downloaded == [FIRST, SECOND]


def test_a_fix_before_the_file_was_archived_keeps_the_original(env):
    A.replace(FIRST, workbook(sheet(NEW)))
    env.run([listed(FIRST)])
    assert env.orders() == [(FIRST, '4501525296')]
    name, = env.storage.list(A.ORIGINALS)
    assert env.storage.read(name) == env.site[FIRST]


def test_a_bad_fix_is_refused(env):
    with pytest.raises(AssertionError):
        A.replace(FIRST, workbook([list(OLD.values())]))
    assert env.storage.list(A.ARCHIVE) == set()


def test_rows_without_a_file_move_to_the_archive(env):
    env.fill_table([db_row(FOI, '1'), db_row(FOI, '2'), db_row(GONE, '3'), db_row(FIRST, '4')])
    env.run([listed(FIRST), listed(GONE)])
    expected = [(FIRST, '4501054924'), (GONE, '3'), (FOI, '1'), (FOI, '2')]
    assert env.orders() == sorted(expected)
    assert len(env.storage.list(A.ROWS)) == 2
    before = env.query('select * from reports order by "report-url", order_id')
    assert env.query('select purpose, volume, order_date, sensitive_order, company_id, "report-period" from reports '
                     'where order_id = \'1\'') == [('שורה, "ציטוט"\nועוד', 10.5, '2015-01-01', 1, None, None)]

    # From here on they come from the archive, even with an empty DB
    with env.engine.begin() as conn:
        conn.execute(text('drop table reports'))
    env.run([listed(FIRST), listed(GONE)])
    assert env.query('select * from reports order by "report-url", order_id') == before

    # Once there is a file, it takes over
    env.site[GONE] = workbook(sheet(NEW))
    env.run([listed(FIRST), listed(GONE)])
    assert (GONE, '4501525296') in env.orders() and (GONE, '3') not in env.orders()


def test_a_run_that_loses_rows_does_not_replace_the_table(env):
    env.fill_table([db_row(FIRST, str(i)) for i in range(10)])
    with pytest.raises(Exception, match='instead of 10'):
        env.run([listed(FIRST)])
    assert len(env.orders()) == 10


def test_the_site_is_down(env):
    env.download = lambda url: env.downloaded.append(url) or (None, 'Failed to download: ConnectTimeout')
    A.download = env.download
    urls = [BASE + '%d/he/x.xlsx' % i for i in range(30)]
    errors = A.archive_reports(urls)
    assert len(errors) == 30
    assert len(env.downloaded) == A.MAX_FAILURES


def test_file_names_are_unique_and_clean():
    urls = [BASE + 'justice/he/\u200f\u200fהסנגוריה - תשלום.XLSX', BASE + 'justice/he/הסנגוריה - תשלום.xlsx', FOI]
    names = [A.file_name(url) for url in urls]
    assert len(set(names)) == 3
    assert names[0].startswith('justice/הסנגוריה_-_תשלום-') and names[0].endswith('.xlsx')
    assert names[2].startswith('foi.gov.il/2015_0-')


def test_left_out_reports_are_not_loaded(env, monkeypatch):
    reviews = {(FIRST, V.file_hash(env.site[FIRST])): V.Review('not-contracts', set(), 'דוח אחר', None),
               (GONE, ''): V.Review('unusable', set(), 'אין קובץ', None)}
    monkeypatch.setattr(L, 'read_reviews', lambda: reviews)
    reports = [listed(FIRST), listed(SECOND, period=2), listed(GONE)]
    env.run(reports)
    assert {url for url, _ in env.orders()} == {SECOND}
    assert dict(env.query('select "report-url", "left-out" from status')) == {
        FIRST: 'not-contracts: דוח אחר', SECOND: None, GONE: 'unusable: אין קובץ'}

    # The review is void when the file is replaced
    env.storage.write(A.ARCHIVE + A.file_name(FIRST), data=workbook(sheet(OLD), sheet(OLD)))
    env.run(reports)
    assert {url for url, _ in env.orders()} == {FIRST, SECOND}


def test_a_review_corrects_the_period(env, monkeypatch):
    reviews = {(FIRST, V.file_hash(env.site[FIRST])): V.Review('correct', set(), 'טעות בכותרת', (2023, 4))}
    monkeypatch.setattr(L, 'read_reviews', lambda: reviews)
    env.run([listed(FIRST)])
    for table in ('reports', 'status'):
        assert {tuple(map(int, row)) for row in env.query(
            'select "report-year", "report-period" from %s' % table)} == {(2023, 4)}
