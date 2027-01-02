"""The government's decisions, policies and procedures, as they are now on gov.il, with copies of the files they link to.
The table also keeps what was removed from the site."""
import copy
import logging
import time

import dataflows as DF
import requests
from pyquery import PyQuery as pq

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic
from datapackage_pipelines_budgetkey.common.object_storage import object_storage
from datapackage_pipelines_budgetkey.common.sanitize_html import sanitize_html

OUTPUT = '/var/datapackages/government_decisions/scraper'

SITE_URL = 'https://www.gov.il'
SEARCH_PAGE_RESULTS_URL = SITE_URL + '/he/api/PolicyApi/Index?PmoMinistersComittee=&skip={skip}&limit={limit}'
TIMEOUT = 180
TRIES = 5
WAIT = 60

DATE_FORMAT = '%Y-%m-%dT%H:%M:%SZ'
RESOURCE = {
    'name': 'gov_decisions',
    'path': 'data/government_decisions.csv',
    'schema': {
        'fields': [
            {'name': 'text', 'type': 'string', 'es:hebrew': True},
            {'name': 'linked_docs', 'type': 'array', 'es:itemType': 'object', 'es:index': False},
            {'name': 'doc_published_date', 'type': 'datetime', 'format': DATE_FORMAT},
            {'name': 'doc_update_date', 'type': 'datetime', 'format': DATE_FORMAT},
            {'name': 'id', 'type': 'string', 'es:index': False},
            {'name': 'office', 'type': 'string'},
            {'name': 'government', 'type': 'string', 'es:keyword': True},
            {'name': 'policy_type', 'type': 'string', 'es:keyword': True},
            {'name': 'procedure_number', 'type': 'integer'},
            {'name': 'procedure_number_str', 'type': 'string', 'es:keyword': True},
            {'name': 'publish_date', 'type': 'datetime', 'format': DATE_FORMAT},
            {'name': 'title', 'type': 'string', 'es:title': True},
            {'name': 'unit', 'type': 'string'},
            {'name': 'update_date', 'type': 'datetime', 'format': DATE_FORMAT},
            {'name': 'url_id', 'type': 'string', 'es:index': False},
            {'name': 'score', 'type': 'number', 'es:score-column': True},
        ],
    },
}


def copy_file(href, filename, session):
    """The address of our copy of a linked file, or None if it can't be downloaded"""
    object_name = 'government_decisions/' + filename
    if object_storage.exists(object_name):
        return object_storage.urlfor(object_name)
    try:
        response = session.get(href, timeout=TIMEOUT)
        if response.status_code == requests.codes.ok:
            return object_storage.write(object_name, data=response.content, public_bucket=True, create_bucket=True)
        logging.warning('Left out a link to %s: status %s', href, response.status_code)
    except Exception as e:
        logging.warning('Left out a link to %s: %r', href, e)


def get_links(content, session):
    links = []
    if '<a' in content:
        for link in pq(content)('a'):
            href = link.attrib.get('href', '')
            if href.startswith('/'):
                href = SITE_URL + href
            filename = href.rpartition('/')[2]
            if not href.startswith('http') or filename == '' or filename.endswith(('.html', '.aspx')):
                continue
            href = copy_file(href, filename, session)
            if href is not None:
                links.append(dict(href=href, title=pq(link).text()))
    return links


def first(values):
    return values[0] if values else None


def parse_decision(result, session):
    number = result.get('ProcedureNumberNumeric')
    offices = result.get('ConnectedOffices')
    return {
        'text': sanitize_html(pq(result['Content']) if result['Content'] else None),
        'linked_docs': get_links(result['Content'], session),
        'doc_published_date': result['DocPublishedDate'],
        'doc_update_date': result['DocUpdateDate'],
        'id': result['ItemUniqueId'],
        'office': offices[0]['Title'] if offices else '',
        'government': first(result.get('PmoGovernmentDesc') or result.get('PmoGovernment')),
        'policy_type': first(result.get('PolicyTypeDesc') or ['']),
        'procedure_number': number if number and number < 2 ** 32 else None,
        'procedure_number_str': result['ProcedureNumber'],
        'publish_date': result['DocPublishedDate'],
        'title': result['Title'],
        'unit': first(result.get('UnitsDesc') or result.get('Units')),
        'update_date': result['DocUpdateDate'],
        'url_id': result['UrlName'],
        'score': 1,
    }


def get_page(session, skip, limit):
    url = SEARCH_PAGE_RESULTS_URL.format(skip=skip, limit=limit)
    return session.get(url, timeout=TIMEOUT).json()


def get_next_page(session, count):
    for _ in range(TRIES):
        try:
            return get_page(session, skip=count, limit=count + 10).get('results') or []
        except Exception as e:
            logging.warning('Failed to load the decisions after the first %d: %r', count, e)
            time.sleep(WAIT)
    raise RuntimeError('Failed %d times to load the decisions after the first %d' % (TRIES, count))


def get_decisions(session):
    """All the decisions, until a page has nothing new"""
    found = set()
    results = get_page(session, skip=0, limit=10)['results']
    while True:
        count = len(found)
        for result in results:
            if result['ItemUniqueId'] not in found:
                found.add(result['ItemUniqueId'])
                yield parse_decision(result, session)
        if len(found) == count:
            return
        results = get_next_page(session, len(found))


def decisions(session):
    return DF.Flow(
        DF.load((dict(resources=[copy.deepcopy(RESOURCE)]), [get_decisions(session)])),
        DF.validate(),
        DF.set_primary_key(['id']),
    )


def flow(*_):
    session = requests.Session()
    session.headers['User-Agent'] = 'kz-data-reader'
    return DF.Flow(
        decisions(session),
        DF.update_package(
            name='government_decisions',
            title='Government Decisions Scraper',
            homepage='https://www.gov.il/he/Departments/policies',
        ),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({'government_decisions': {'resource-name': 'gov_decisions', 'mode': 'update'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
