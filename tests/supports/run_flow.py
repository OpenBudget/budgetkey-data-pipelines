import csv
import json
import sqlite3

import dataflows as DF
import pytest
from dataflows.processors.dumpers.to_path import PathDumper


def prepare(module, table, rows, types, tmp_path, monkeypatch):
    """Writes `rows` as the input of the pipeline of `module`, and makes the table of a previous run in SQLite"""
    db = tmp_path / 'db.sqlite'
    monkeypatch.setenv('DPP_DB_ENGINE', 'sqlite:///%s' % db)
    monkeypatch.setattr(module, 'INPUT', str(tmp_path / 'input' / 'datapackage.json'))
    monkeypatch.setattr(module, 'OUTPUT', str(tmp_path / 'output'))
    DF.Flow(
        rows,
        DF.update_resource(-1, name='supports', path='data/supports.csv'),
        *[DF.set_type(name, **(dict(type=type) if isinstance(type, str) else type)) for name, type in types.items()],
        DF.update_package(name='input', title='Input'),
        DF.dump_to_path(str(tmp_path / 'input')),
    ).process()
    connection = sqlite3.connect(str(db))
    connection.row_factory = sqlite3.Row
    with connection:
        connection.execute('create table %s (old text)' % table)
    return connection


def run_flow(module, table, rows, types, tmp_path, monkeypatch):
    """Runs the pipeline of `module` from end to end on `rows`, with files in tmp_path and a table in SQLite.
    Returns the package in the flow, the written package, the rows of the file and of the table, and the database"""
    connection = prepare(module, table, rows, types, tmp_path, monkeypatch)
    package, _ = module.flow().process()

    with open(tmp_path / 'output' / 'datapackage.json') as f:
        written = json.load(f)
    with open(tmp_path / 'output' / 'data' / 'supports.csv', newline='') as f:
        file_rows = list(csv.DictReader(f))
    table_rows = [dict(row) for row in connection.execute('select * from %s' % table)]
    return package.descriptor, written, file_rows, table_rows, connection


def check_table_stays_when_files_fail(module, table, rows, types, tmp_path, monkeypatch):
    """The table is replaced last: when the files can't be written, the one of the previous run stays"""
    connection = prepare(module, table, rows, types, tmp_path, monkeypatch)
    write = PathDumper.write_file_to_output

    def fail(self, filename, path):
        if path == 'datapackage.json':
            raise OSError('No space left')
        return write(self, filename, path)

    monkeypatch.setattr(PathDumper, 'write_file_to_output', fail)
    with pytest.raises(Exception, match='No space left'):
        module.flow().process()
    assert [column['name'] for column in connection.execute('pragma table_info(%s)' % table)] == ['old']
