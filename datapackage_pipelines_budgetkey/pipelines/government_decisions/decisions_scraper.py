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
PAGE_SIZE = 50      # The site doesn't give more
TIMEOUT = 180
TRIES = 5
WAIT = 60

DATE_FORMAT = '%Y-%m-%dT%H:%M:%SZ'
NO_DATE = '0001-'      # The site gives the year 1 for a few decisions without a date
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


def get_date(value):
    return None if value and value.startswith(NO_DATE) else value


def parse_decision(result, session):
    number = result.get('ProcedureNumberNumeric')
    offices = result.get('ConnectedOffices')
    return {
        'text': sanitize_html(pq(result['Content']) if result['Content'] else None),
        'linked_docs': get_links(result['Content'], session),
        'doc_published_date': get_date(result['DocPublishedDate']),
        'doc_update_date': get_date(result['DocUpdateDate']),
        'id': result['ItemUniqueId'],
        'office': offices[0]['Title'] if offices else '',
        'government': first(result.get('PmoGovernmentDesc') or result.get('PmoGovernment')),
        'policy_type': first(result.get('PolicyTypeDesc') or ['']),
        'procedure_number': number if number and number < 2 ** 32 else None,
        'procedure_number_str': result['ProcedureNumber'],
        'publish_date': get_date(result['DocPublishedDate']),
        'title': result['Title'],
        'unit': first(result.get('UnitsDesc') or result.get('Units')),
        'update_date': get_date(result['DocUpdateDate']),
        'url_id': result['UrlName'],
        'score': 1,
    }


def get_page(session, skip):
    """The results from this place in the list on, and the length of the whole list"""
    url = SEARCH_PAGE_RESULTS_URL.format(skip=skip, limit=skip + PAGE_SIZE)
    for _ in range(TRIES):
        try:
            page = session.get(url, timeout=TIMEOUT).json()
            results, total = page['results'] or [], page['total']
            assert results or skip >= total, 'An empty page before the end'
            return results, total
        except Exception as e:
            logging.warning('Failed to load the decisions from place %d: %r', skip, e)
            time.sleep(WAIT)
    raise RuntimeError('Failed %d times to load the decisions from place %d' % (TRIES, skip))


def get_results(session):
    """The whole list. Our place in it is the number of results that we got, including those that the list repeats"""
    skip, total = 0, 1
    while skip < total:
        results, total = get_page(session, skip)
        yield from results
        skip += len(results)


def get_decisions(session):
    found = set()
    for result in get_results(session):
        if result['ItemUniqueId'] not in found:
            found.add(result['ItemUniqueId'])
            yield parse_decision(result, session)
    assert found, 'The site has no decisions'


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
