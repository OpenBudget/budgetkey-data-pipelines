"""The partnerships, from a file in this folder"""
import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = 'partnerships.xlsx'
OUTPUT = '/var/datapackages/entities/partnerships'


def partnerships():
    return DF.Flow(
        DF.set_type('id', type='string', transform=str),
        DF.set_type('name_en', type='string', transform=str),
        DF.set_type('partnership_registration_date', type='date', format='%d/%m/%Y'),
        DF.set_type('partnership_city', type='string'),
        DF.set_type('partnership_street', type='string', transform=str),
        DF.set_type('partnership_house_number', type='string', transform=str),
        DF.set_type('partnership_zipcode', type='string', transform=str),
        DF.set_type('partnership_pob', type='string', transform=str),
        DF.set_type('partnership_country', type='string'),
        DF.set_type('partnership_located_at', type='string', transform=str),
        DF.add_field('kind_he', type='string', default='שותפות'),
        DF.update_resource(-1, name='partnerships'),
        DF.add_computed_field([{'operation': 'constant', 'target': 'kind', 'with': 'partnership'}]),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT),
        partnerships(),
        DF.update_package(name='partnerships-registry', title='רשימת שותפויות'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({'partnerships': {'resource-name': 'partnerships'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
