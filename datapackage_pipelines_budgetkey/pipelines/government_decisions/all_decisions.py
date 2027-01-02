"""All the decisions in the table, including those that the site doesn't have anymore and so aren't in the scraper's file"""
import dataflows as DF

from datapackage_pipelines_budgetkey.processors import add_sql_resource

SCRAPER = '/var/datapackages/government_decisions/scraper/datapackage.json'
OUTPUT = '/var/datapackages/government_decisions'


def flow(*_):
    return DF.Flow(
        # The fields' attributes are from the scraper's file
        add_sql_resource.flow(dict(datapackage=SCRAPER, resource='gov_decisions', table='government_decisions')),
        DF.update_package(
            name='government_decisions',
            title='Government Decisions',
            homepage='https://www.gov.il/he/Departments/policies',
        ),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
