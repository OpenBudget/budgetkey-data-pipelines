"""The Ottoman associations, from a file that the Ministry of Interior published (the pipeline's first step loads it)"""
import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

OUTPUT = '/var/datapackages/entities/ottoman'
SOURCE = 'https://www.gov.il/BlobFolder/dynamiccollectorresultitem/foi6364/he/%D7%9E%D7%A9%D7%A8%D7%93%20%D7%94%D7%A4%D7%A0%D7%99%D7%9D%20-%20%D7%90%D7%92%D7%95%D7%93%D7%95%D7%AA%20%D7%A2%D7%95%D7%AA%D7%9E%D7%A0%D7%99%D7%95%D7%AA.xls'


def process_row(row):
    if len(row['id']) < 9:
        return None
    row['id'] = row['id'][:9]
    row['name'] = row['name'].strip(' \n\t.')
    row['address'] = row['address'].strip() if row['address'] else None
    return row


def fix_values(rows):
    for row in rows:
        row = process_row(row)
        if row is not None:
            yield row


def associations():
    return DF.Flow(
        DF.add_computed_field([{'operation': 'constant', 'target': 'kind', 'with': 'ottoman-association'}]),
        DF.concatenate(
            dict(
                id=['מספר ישות'],
                name=['שם הישות (שם האגודה)'],
                address=['כתובת'],
                kind=[],
            ),
            target=dict(name='ottoman-association-registry'),
        ),
        DF.set_type('id', type='string'),
        fix_values,
    )


def flow(*_):
    return DF.Flow(
        DF.printer(),
        associations(),
        DF.update_package(
            name='ottoman-association-registry',
            title='רשימת אגודות עותומניות',
            revision='2026-07-05T00:00:00',
            sources=[dict(title='אתר היחידה לחופש המידע', path=SOURCE)],
        ),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({'ottoman_associations': {'resource-name': 'ottoman-association-registry'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
