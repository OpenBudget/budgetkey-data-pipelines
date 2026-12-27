import re
from fuzzywuzzy import fuzz

from datapackage_pipelines.wrapper import process

from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_period import report_period


def process_row(row, *_):
    title = row.get('report-title')
    publisher = row.get('report-publisher')

    # Fix bad hyphens
    title = title.replace('–', '-')

    # Calculate subunit
    subunit = re.split('((20\d\d)|(רבעון\s+[1-4]))\s*-?\s*', title)[-1]
    if fuzz.partial_ratio(publisher, subunit) > 80:
        subunit = publisher

    # Fix bad titles
    if title.startswith('תקשרויות '):
        title = 'ה' + title

    year, period = report_period(title, row['report-url'], row['report-date'])
    row.update({
        'report-year': year,
        'report-period': period,
        'report-title': title,
        'report-subunit': subunit
    })
    return row


def modify_datapackage(dp, *_):
    dp['resources'][0]['schema']['fields'].extend([
        {
            'name': 'report-subunit',
            'type': 'string'
        },
        {
            'name': 'report-year',
            'type': 'integer'
        },
        {
            'name': 'report-period',
            'type': 'integer'
        },
    ])
    return dp

process(modify_datapackage=modify_datapackage,
        process_row=process_row)