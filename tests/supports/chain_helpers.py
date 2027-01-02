"""Runs the flows of the supports' chain from end to end, with files in tmp_path and a table in SQLite"""
import csv
import json
import sqlite3

import dataflows as DF


def write_package(folder, rows, types=None):
    DF.Flow(
        rows,
        DF.update_resource(-1, name='supports', path='data/supports.csv'),
        *[DF.set_type(name, type=type) for name, type in (types or {}).items()],
        DF.dump_to_path(str(folder)),
    ).process()


def read_package(folder):
    """The datapackage.json, and the rows of the file as they're written"""
    with open(folder / 'datapackage.json') as f:
        package = json.load(f)
    resource, = package['resources']
    with open(folder / resource['path'], newline='') as f:
        return package, list(csv.DictReader(f))


def attributes(package):
    """The attributes of each field that matter to the readers"""
    return {field['name']: {k: v for k, v in field.items() if k.startswith('es:') or k == 'constraints'}
            for field in package['resources'][0]['schema']['fields']}


def connect(tmp_path, monkeypatch, old_table):
    """A database with the table of a previous run, which the flow should replace"""
    path = tmp_path / 'db.sqlite'
    monkeypatch.setenv('DPP_DB_ENGINE', 'sqlite:///%s' % path)
    connection = sqlite3.connect(str(path))
    connection.row_factory = sqlite3.Row
    with connection:
        connection.execute('create table %s (old text)' % old_table)
    return connection


def table_rows(connection, table):
    return [dict(row) for row in connection.execute('select * from %s' % table)]


def key_columns(connection, table):
    return [c['name'] for c in connection.execute('pragma table_info(%s)' % table) if c['pk']]


def table_names(connection):
    return [name for name, in connection.execute("select name from sqlite_master where type = 'table'")]
