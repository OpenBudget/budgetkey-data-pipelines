"""The public endowments, from a file in this folder"""
import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = 'endowments.xlsx'
OUTPUT = '/var/datapackages/entities/endowments'


def split(value):
    return value.split(',') if value else []


def endowments():
    return DF.Flow(
        DF.set_type('id', type='string'),
        DF.set_type('registration_year', type='integer'),
        DF.set_type('endower', type='string'),
        DF.set_type('areas_of_activity', type='array', **{'es:itemType': 'string'}, transform=split),
        DF.set_type('areas_of_activity_secondary', type='array', **{'es:itemType': 'string'}, transform=split),
        DF.set_type('endowment_size', type='number'),
        DF.set_type('last_report_year', type='integer'),
        DF.set_type('management_method', type='string'),
        DF.set_type('kind_he', type='string'),
        DF.update_resource(-1, name='endowments'),
        DF.add_computed_field([{'operation': 'constant', 'target': 'kind', 'with': 'endowment'}]),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT),
        endowments(),
        DF.update_package(name='endowments-registry', title='רשימת הקדשים ציבוריים'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({'endowments': {'resource-name': 'endowments'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
