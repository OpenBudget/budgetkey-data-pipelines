import csv
import json
import sqlite3
from collections import namedtuple

import dataflows as DF
from dataflows.processors.dumpers.to_path import PathDumper

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import AtomicSQLDumper

Output = namedtuple('Output', ['package', 'resource', 'rows', 'text', 'written'])


def run_flow(flow, folder, monkeypatch):
    """Runs the whole flow of a pipeline, which writes to the folder. Returns the package and the resource as they are in
    datapackage.json, the rows and the text of the data file, and the order in which the file and the table were done"""
    written = []
    for dumper, name in ((PathDumper, 'file'), (AtomicSQLDumper, 'table')):
        def finalize(self, original=dumper.finalize, name=name):
            original(self)
            written.append(name)
        monkeypatch.setattr(dumper, 'finalize', finalize)
    dp, _ = DF.Flow(flow).process()
    monkeypatch.undo()
    # dpp needs the mark on what the flow returns
    assert [r['dpp:streaming'] for r in dp.descriptor['resources']] == [True]
    package = json.loads((folder / 'datapackage.json').read_text(encoding='utf-8'))
    resource, = package['resources']
    with open(str(folder / resource['path']), newline='', encoding='utf-8') as f:
        text = f.read()
    return Output(package, resource, list(csv.DictReader(text.splitlines())), text, written)


def table(path, name):
    """The rows of a table in an SQLite file, and its primary key"""
    connection = sqlite3.connect(str(path))
    connection.row_factory = sqlite3.Row
    key = [column['name'] for column in connection.execute('pragma table_info("%s")' % name) if column['pk']]
    return [dict(row) for row in connection.execute('select * from "%s"' % name)], key


def write_package(folder, name, fields, rows, **schema):
    """A package with one resource, as another pipeline would leave it"""
    (folder / 'data').mkdir(parents=True)
    DF.Flow(
        DF.load((dict(name=name, resources=[dict(name=name, path='data/%s.csv' % name, schema=dict(fields=fields, **schema))]),
                 [iter(rows)])),
        DF.dump_to_path(str(folder)),
    ).process()
    return str(folder / 'datapackage.json')
