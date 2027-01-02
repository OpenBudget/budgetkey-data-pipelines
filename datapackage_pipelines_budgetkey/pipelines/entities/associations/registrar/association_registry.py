"""The associations in the registrar's file at data.gov.il: their numbers, names and registration dates"""
import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic
from datapackage_pipelines_budgetkey.processors import data_gov_il_resource

OUTPUT = '/var/datapackages/entities/associations/registrar'


def associations():
    return DF.Flow(
        DF.concatenate(
            dict(
                Association_Number=['מספר עמותה'],
                Association_Registration_Date=['תאריך רישום עמותה'],
                Association_Name=['שם עמותה בעברית'],
            ),
            target=dict(name='association-registry'),
        ),
        DF.set_type('Association_Registration_Date', type='date', format='%d/%m/%Y'),
        DF.set_type('Association_Number', type='string'),
    )


def flow(*_):
    return DF.Flow(
        data_gov_il_resource.flow({
            'dataset-name': 'moj-amutot',
            'resource-id': 'be5b7935-3922-45d4-9638-08871b17ec95',
        }),
        associations(),
        DF.update_package(name='association-registry', title='עמותות פעילות מרשם העמותות'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({'association_registry': {'resource-name': 'association-registry'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
