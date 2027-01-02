from decimal import Decimal
from unittest import mock

import pytest
from dataflows.processors.dumpers.to_path import PathDumper

from datapackage_pipelines_budgetkey.pipelines.supports import assign_keys
from .chain_helpers import connect, key_columns, read_package, table_names, table_rows, write_package

TABLE = 'raw_supports_with_keys'
ANY_OF_BOTH = mock.ANY      # Chosen by the order of a set, so it may change from run to run
TYPES = dict(year_requested='integer', budget_code='string', support_title='string', recipient='string',
             amount_approved='number')


def support(year, code, title, approved='100', recipient='עמותה לדוגמה'):
    return dict(year_requested=year, budget_code=code, support_title=title, recipient=recipient,
                amount_approved=Decimal(approved))


def run(tmp_path, monkeypatch, *rows):
    write_package(tmp_path / 'input', rows, TYPES)
    monkeypatch.setattr(assign_keys, 'INPUT', str(tmp_path / 'input' / 'datapackage.json'))
    monkeypatch.setattr(assign_keys, 'OUTPUT', str(tmp_path / 'output'))
    package, _ = assign_keys.flow().process()
    return package.descriptor


@pytest.fixture
def keys(tmp_path, monkeypatch):
    connect(tmp_path, monkeypatch, TABLE)

    def func(*rows):
        """The program_key of each row, in the order of the output: by year and budget code"""
        run(tmp_path, monkeypatch, *rows)
        return [row['program_key'] for row in read_package(tmp_path / 'output')[1]]
    return func


def test_the_pipeline_from_end_to_end(tmp_path, monkeypatch):
    db = connect(tmp_path, monkeypatch, TABLE)
    in_flow = run(tmp_path, monkeypatch,
                  support(2020, '0000000002', 'תכנית ב'),
                  support(2019, '0000000002', 'תכנית ב', approved='0.5'),
                  support(2019, '0000000001', 'תכנית א', recipient='ראשונה'),
                  support(2019, '0000000001', 'תכנית א', recipient='שנייה'))
    written, rows = read_package(tmp_path / 'output')
    assert rows == [
        dict(year_requested=year, budget_code=code, support_title=title, recipient=recipient, amount_approved=amount,
             program_key=key)
        for year, code, title, recipient, amount, key in [
            ('2019', '0000000001', 'תכנית א', 'ראשונה', '100', '0000000001_תכניתא'),
            ('2019', '0000000001', 'תכנית א', 'שנייה', '100', '0000000001_תכניתא'),
            ('2019', '0000000002', 'תכנית ב', 'עמותה לדוגמה', '0.5', '0000000002_תכניתב'),
            ('2020', '0000000002', 'תכנית ב', 'עמותה לדוגמה', '100', '0000000002_תכניתב'),
        ]]
    assert (written['name'], written['title'], written['revision']) \
        == ('all-supports-with-keys', 'All support data with entities', '2025-12-01-01')
    resource, = written['resources']
    assert (resource['name'], resource['path']) == ('supports', 'data/supports.csv')
    assert [f['name'] for f in resource['schema']['fields']] == [*TYPES, 'program_key']
    assert in_flow['resources'][0]['dpp:streaming'] is True     # Without it, dpp fails

    assert table_names(db) == [TABLE]
    assert [{k: str(v) for k, v in row.items()} for row in table_rows(db, TABLE)] \
        == [dict(row, amount_approved=str(float(row['amount_approved']))) for row in rows]
    assert key_columns(db, TABLE) == []


def test_the_table_stays_when_the_files_fail(tmp_path, monkeypatch):
    db = connect(tmp_path, monkeypatch, TABLE)

    def fail(*_):
        raise OSError('No space left')

    monkeypatch.setattr(PathDumper, 'write_file_to_output', fail)
    with pytest.raises(Exception, match='No space left'):
        run(tmp_path, monkeypatch, support(2019, '0000000001', 'תכנית א'))
    assert [c['name'] for c in db.execute('pragma table_info(%s)' % TABLE)] == ['old']


def test_a_program_keeps_its_key_when_its_code_changes(keys):
    assert keys(support(2018, '0000000001', 'תכנית א'), support(2019, '0000000009', 'תכנית א')) \
        == ['0000000001_תכניתא'] * 2


def test_a_program_keeps_its_key_when_its_title_changes(keys):
    assert keys(support(2018, '0000000001', 'תכנית א'), support(2019, '0000000001', 'שם חדש'),
                support(2020, '0000000008', 'שם חדש')) == ['0000000001_תכניתא'] * 3


def test_only_the_first_15_hebrew_letters_of_the_title_count(keys):
    assert keys(support(2018, '0000000001', 'אבגדהוזחטי 2018 כלמנסעפצ'), support(2019, '0000000002', 'אבגדהוזחטי: כלמנסתתת')) \
        == ['0000000001_אבגדהוזחטיכלמנס'] * 2


def test_the_same_code_and_title_win_over_only_one_of_them(keys):
    assert keys(
        support(2018, '0000000001', 'תכנית א'),
        support(2018, '0000000002', 'תכנית ב'),
        support(2019, '0000000002', 'תכנית ב'),
        support(2020, '0000000002', 'תכנית א'),     # The code of one, the title of the other
        support(2021, '0000000001', 'תכנית א'),
    ) == ['0000000001_תכניתא', '0000000002_תכניתב', '0000000002_תכניתב', ANY_OF_BOTH, '0000000001_תכניתא']


def test_two_titles_in_the_same_year_are_two_programs(keys):
    assert keys(support(2018, '0000000001', 'תכנית א'), support(2018, '0000000001', 'תכנית ב')) \
        == ['0000000001_תכניתא', '0000000001_תכניתב']


def test_the_same_title_in_the_same_year_is_one_program_only_in_the_same_ministry(keys):
    assert keys(support(2018, '0020000001', 'תכנית א'), support(2018, '0020000002', 'תכנית א'),
                support(2018, '0030000001', 'תכנית א')) \
        == ['0020000001_תכניתא', '0020000001_תכניתא', '0030000001_תכניתא']


def test_what_has_no_approved_amount_makes_no_program(keys):
    assert keys(
        support(2018, '0000000001', 'תכנית א', approved='0'),
        support(2018, '0000000002', 'תכנית ב', approved='0', recipient='לא אושרה'),
        support(2018, '0000000002', 'תכנית ב', approved='7'),
        support(2019, '0000000001', 'תכנית א', approved='-5'),
    ) == ['', '0000000002_תכניתב', '0000000002_תכניתב', '']


def test_without_a_title_there_is_no_key(keys):
    assert keys(support(2018, '0000000001', None), support(2018, '0000000002', 'אינו מוקצה')) == ['', '']


def test_fails_on_a_title_without_hebrew(keys):
    with pytest.raises(Exception):
        keys(support(2018, '0000000001', 'COVID 19'))
