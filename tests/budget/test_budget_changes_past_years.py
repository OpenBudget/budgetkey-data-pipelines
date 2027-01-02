import io
import zipfile

import pytest

from datapackage_pipelines_budgetkey.pipelines.budget.national.changes import past_years

DATA, EXPLAIN = 'approv_data', 'approv_explain'
PATH = 'yearly-budgets/BudgetChanges_past_approv_'


def data(year, codes):
    rows = '\r\n'.join('="%d",="04","%s"' % (year, code) for code in codes)
    text = 'דו"ח שינויים מאושרים\r\nתאריך הפקת הקובץ: 03/09/2026\r\n  \r\n שנה,סעיף,מספר בקשה\r\n' + rows
    return text.encode('windows-1255')


def explanations(*names):
    out = io.BytesIO()
    with zipfile.ZipFile(out, 'w') as z:
        for name in names:
            z.writestr(name, 'text')
    return out.getvalue()


class Storage(dict):
    exists = dict.__contains__
    read = dict.__getitem__

    def list(self, prefix):
        return {name for name in self if name.startswith(prefix)}

    def write(self, name, data, **_):
        self[name] = data


@pytest.fixture
def storage(monkeypatch):
    storage = Storage({PATH + 'data_2025.csv': data(2025, [1]), 'yearly-budgets/other_2026.xlsx': b''})
    monkeypatch.setattr(past_years, 'object_storage', storage)
    return storage


def test_copy_follows_the_current_file(storage):
    for codes in ([1], [1, 2], [1, 2, 3]):
        current = data(2026, codes)
        assert past_years.with_past_years(DATA, current) == [(2026, current)]
        assert storage[PATH + 'data_2026.csv'] == current


def test_past_year_is_loaded_from_the_copy_after_the_switch(storage):
    last = data(2026, [1, 2])
    past_years.with_past_years(DATA, last)
    first = data(2027, [1])
    assert past_years.with_past_years(DATA, first) == [(2026, last), (2027, first)]
    assert storage[PATH + 'data_2026.csv'] == last
    assert storage[PATH + 'data_2027.csv'] == first


def test_new_year_without_changes_yet(storage):
    last = data(2026, [1, 2])
    past_years.with_past_years(DATA, last)
    assert past_years.with_past_years(DATA, data(2027, [])) == [(2026, last)]


def test_each_file_switches_by_itself(storage):
    docs = explanations('2026_01_201.docx', '2026_02_003.docx')
    past_years.with_past_years(DATA, data(2026, [1]))
    past_years.with_past_years(DATA, data(2027, [1]))
    assert past_years.with_past_years(EXPLAIN, docs) == [(2026, docs)]
    new = explanations('2027_01_001.docx')
    assert past_years.with_past_years(EXPLAIN, new) == [(2026, docs), (2027, new)]


def test_the_same_file_is_not_saved_again(storage, monkeypatch):
    current = data(2026, [1])
    past_years.with_past_years(DATA, current)
    monkeypatch.setattr(Storage, 'write', None)
    assert past_years.with_past_years(DATA, current) == [(2026, current)]


def test_smaller_file_does_not_replace_the_copy(storage):
    full = data(2026, [1, 2, 3])
    past_years.with_past_years(DATA, full)
    past_years.with_past_years(DATA, data(2026, [1]))
    assert storage[PATH + 'data_2026.csv'] == full


@pytest.mark.parametrize('key,content', [
    (DATA, b'<html>Just a moment...</html>'),
    (DATA, data(2026, [1]) + b'\r\n="2027",="04","1"'),
    (EXPLAIN, b'<html>Just a moment...</html>'),
])
def test_bad_files_fail_and_are_not_saved(storage, key, content):
    before = dict(storage)
    with pytest.raises(Exception):
        past_years.with_past_years(key, content)
    assert storage == before


def test_missing_copy_fails(storage):
    with pytest.raises(AssertionError, match='Missing copies'):
        past_years.with_past_years(DATA, data(2027, [1]))
