"""The companies of the scraper, with the lines of their addresses"""
import dataflows as DF

from datapackage_pipelines_budgetkey.pipelines.entities.companies.registrar.csv_format import PlainBooleans

INPUT = '/var/datapackages/entities/companies/scraper/datapackage.json'
OUTPUT = '/var/datapackages/entities/companies/registrar/details'


def address_lines(row):
    lines = []
    if row['company_street'] and row['company_street_number'] and row['company_city']:
        lines.append('{company_street} {company_street_number}, {company_city}'.format(**row))
    elif row['company_pob'] and row['company_city'] and row['company_postal_code']:
        lines.append('ת.ד.{company_pob} {company_city} {company_postal_code}'.format(**row))
    if row['company_country'] and row['company_country'] != 'ישראל':
        lines.append(row['company_country'])
    if row['company_located_at']:
        lines.append('אצל: {company_located_at}'.format(**row))
    return lines


def details():
    return DF.Flow(
        DF.add_field('company_address_lines', 'array', default=address_lines, **{'es:itemType': 'string'}),
        DF.set_type('company_last_report_year', type='integer'),
        DF.set_type('company_postal_code', type='string'),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='company-details'),
        DF.printer(),
        details(),
        DF.update_package(name='company-details', title='נתונים פומביים על חברות המופיעים באתר רשם החברות'),
        DF.dump_to_path(OUTPUT, file_formatters={'csv': PlainBooleans}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
