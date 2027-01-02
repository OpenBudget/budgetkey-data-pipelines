"""The companies in the registrar's file at data.gov.il"""
from dataflows import (
    Flow, concatenate, dump_to_path, printer, set_primary_key, set_type, update_package, update_resource
)
from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic
from datapackage_pipelines_budgetkey.pipelines.entities.companies.registrar.csv_format import PlainBooleans
from datapackage_pipelines_budgetkey.processors import data_gov_il_resource

OUTPUT = '/var/datapackages/entities/companies/scraper'

# Map the original column headers (in Hebrew) to the new column names (in English)
COLUMN_HEADERS_MAPPER = {
    'שם חברה': 'company_name',
    'מספר חברה':'id',
    'שם באנגלית':'company_name_eng',
    'סוג תאגיד':'company_type',
    'סטטוס חברה':'company_status',
    'תת סטטוס':'company_sub_status',
    'תאור חברה':'company_description',
    'מטרת החברה':'company_goal',
    'תאריך התאגדות':'company_registration_date',
    'חברה ממשלתית':'company_is_government',
    'מגבלות':'company_limit',
    'מפרה':'company_is_mafera',
    'שנה אחרונה של דוח שנתי (שהוגש)':'company_last_report_year',
    'שם עיר':'company_city',
    'שם רחוב':'company_street',
    'מספר בית':'company_street_number',
    'מיקוד':'company_postal_code',
    'ת.ד.':'company_pob',
    'מדינה':'company_country',
    'אצל':'company_located_at',
}



def _get_columns_mapping_dict():
    """
    Prepares the dict object for the concatenate function, which 'creates' new column names for existing column data

    Returns:
        dict: A dict of format {'new_column_header': ['original_column_header]},
    """

    columns_mapping_dict = {}
    for original_header in COLUMN_HEADERS_MAPPER:
        new_header = COLUMN_HEADERS_MAPPER[original_header]
        columns_mapping_dict[new_header] = [original_header]
    return columns_mapping_dict


def clear_bool_values(package):
    for res in package.pkg.descriptor['resources']:
        for field in res['schema']['fields']:
            if 'falseValues' in field:
                del field['falseValues']
            if 'trueValues' in field:
                del field['trueValues']
    yield package.pkg
    yield from package


def fix_values():
    def func(row):
        row['מספר חברה'] = str(row['מספר חברה']) if row['מספר חברה'] is not None else row['מספר חברה']
        row['מיקוד'] = str(row['מיקוד']) if row['מיקוד'] is not None else row['מיקוד']
        row['ת.ד.'] = str(row['ת.ד.']) if row['ת.ד.'] is not None else row['ת.ד.']
        for k, v in list(row.items()):
            if isinstance(v, str) and '~' in v:
                row[k] = v.replace('~', '״')
    return func


companies = {
    'dataset-name': 'ica_companies',
    # 'resource-name': 'רשימת החברות'
    'resource-id': 'f004176c-b85f-4542-8901-7b3176f9a054'
}


def read_companies():
    return Flow(
        fix_values(),
        concatenate(_get_columns_mapping_dict(), target=dict(name='company-details')),
        set_type('id', type='string'),
        set_type('company_street_number', type='string'),
        set_type('company_registration_date', type='date', format='%d/%m/%Y'),
        set_type('company_is_government', type='boolean', falseValues=['לא'], trueValues=['כן']),
        set_type('company_is_mafera', type='boolean', falseValues=['לא'], trueValues=['מפרה', 'התראה']),
        set_type('company_last_report_year', type='integer'),
        set_type('company_postal_code', type='string'),
        # The source's PO box column is sometimes all digits, which made the inferred type integer; downstream it
        # becomes entities' details.pob, which Elasticsearch has mapped as text, so a type change breaks indexing.
        set_type('company_pob', type='string', transform=lambda v: None if v is None else str(v)),
        clear_bool_values,
        set_primary_key(['id'], resources='company-details'),
    )


def flow(*_):
    return Flow(
        data_gov_il_resource.flow(companies),
        read_companies(),
        printer(),
        update_package(name='company-registry', title='חברות פעילות מתוך רשם החברות'),
        dump_to_sql_atomic({'company_details': {'resource-name': 'company-details'}}),
        dump_to_path(OUTPUT, file_formatters={'csv': PlainBooleans}),
        update_resource(-1, **{'dpp:streaming': True}),
    )
