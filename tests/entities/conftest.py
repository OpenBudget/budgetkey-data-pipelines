import json
import sqlite3

import pytest
import dataflows as DF

from datapackage_pipelines_budgetkey.common import dump_to_sql_atomic


@pytest.fixture
def run_flow(monkeypatch, tmp_path):
    """Runs the whole flow of a pipeline, into a temporary folder and database.
    Returns the package, the lines of the data file, the columns (name, type, is it in the primary key) and the rows
    of the table"""
    def run(module, table, *before):
        db = tmp_path / 'db.sqlite'
        monkeypatch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s' % db)
        monkeypatch.setattr(module, 'OUTPUT', str(tmp_path / 'out'))
        # The table is replaced only after the file was written
        was_written = []
        original = dump_to_sql_atomic.swap

        def swap(*args):
            was_written.append((tmp_path / 'out' / 'datapackage.json').exists())
            original(*args)
        with monkeypatch.context() as patch:
            patch.setattr(dump_to_sql_atomic, 'swap', swap)
            dp, _ = DF.Flow(*before, module.flow()).process()
        assert was_written == [True]
        # dpp needs the mark on what the flow returns, and it mustn't be in the file
        assert [r['dpp:streaming'] for r in dp.descriptor['resources']] == [True]
        package = json.loads((tmp_path / 'out' / 'datapackage.json').read_text())
        data = (tmp_path / 'out' / package['resources'][0]['path']).read_text().splitlines()
        assert 'dpp:streaming' not in package['resources'][0]
        connection = sqlite3.connect(str(db))
        assert list(connection.execute("select name from sqlite_master where type='table'")) == [(table,)]
        columns = [(name, kind, bool(key)) for _, name, kind, _, _, key in connection.execute('pragma table_info("%s")' % table)]
        return package, data, columns, list(connection.execute('select * from "%s"' % table))
    return run


@pytest.fixture
def excel(tmp_path):
    def write(rows):
        import openpyxl
        book = openpyxl.Workbook()
        book.active.append(list(rows[0]))
        for row in rows:
            book.active.append(list(row.values()))
        path = str(tmp_path / 'input.xlsx')
        book.save(path)
        return path
    return write
