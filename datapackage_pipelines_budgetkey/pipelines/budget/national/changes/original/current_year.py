import dataflows as DF

from datapackage_pipelines.utilities.resources import PROP_STREAMING
from datapackage_pipelines_budgetkey.processors.resource_without_excel_formulas_lib \
    import download, iter_content_without_excel_formulas
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.past_years import with_past_years
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.current_year_urls \
    import get_current_year_urls

# Discovered-url keys of the current-year data files. The URLs
# are discovered from the gov.il page (see current_year_urls.py) rather than
# hardcoded, since they carry a weekly-changing date.
APPROVED, PENDING = 'approv_data', 'vaada_data'

TABULATOR = {'encoding': 'windows-1255', 'headers': 4}


def data_resource(name, content):
    headers, rows = iter_content_without_excel_formulas(content, {'tabulator': TABULATOR})
    schema = {'fields': [{'name': h, 'type': 'string'} for h in headers]}
    return rows, DF.update_resource(
        -1, name=name, path='data/%s.csv' % name, schema=schema, **{PROP_STREAMING: True}
    )


def flow(*_):
    urls = get_current_year_urls()
    resources = [
        ('changes_%d' % year, content)
        for year, content in with_past_years(APPROVED, download(urls[APPROVED]))
    ]
    resources.append(('pending_changes_current', download(urls[PENDING])))
    steps = []
    for name, content in resources:
        rows, update = data_resource(name, content)
        steps.append(rows)
        steps.append(update)
    return DF.Flow(*steps)


if __name__ == '__main__':
    DF.Flow(flow(), DF.printer()).process()
