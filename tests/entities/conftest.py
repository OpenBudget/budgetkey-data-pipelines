import json
import sqlite3

import pytest
import dataflows as DF


@pytest.fixture
def run_flow(monkeypatch, tmp_path):
    """Runs the whole flow of a pipeline, into a temporary folder and database.
    Returns the package, the lines of the data file and the rows of the table"""
    def run(module, table, *before):
        db = tmp_path / 'db.sqlite'
        monkeypatch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s' % db)
        monkeypatch.setattr(module, 'OUTPUT', str(tmp_path / 'out'))
        DF.Flow(*before, module.flow()).process()
        package = json.loads((tmp_path / 'out' / 'datapackage.json').read_text())
        data = (tmp_path / 'out' / package['resources'][0]['path']).read_text().splitlines()
        return package, data, list(sqlite3.connect(str(db)).execute('select * from "%s"' % table))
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
