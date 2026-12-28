import os
import logging
import requests
import json
import time
import shutil
import tempfile
from pyquery import PyQuery as pq

# ALL_PACKAGES_URL = 'https://data.gov.il/api/3/action/package_search?rows=10000'
# The version number is needed: without it ('/api/action/...') the site returns an HTML 404 page
PACKAGE_GET_URL = 'https://data.gov.il/api/3/action/package_show?id='
PACKAGE_PAGE_URL = 'https://data.gov.il/dataset/'
BASE_PATH = os.path.dirname(__file__)
HEADERS = {
    'User-Agent': 'datagov-external-client'
}
# def get_all_packages():
#     return requests.get(ALL_PACKAGES_URL, headers=HEADERS).json()['result']['results']


class LazyDriver():
    """Creates the Chrome driver on the first call, and returns the same one on the next calls.

    Accepts a function that creates a driver, or a driver that already exists.
    """

    def __init__(self, gcd):
        self.gcd = gcd

    def __call__(self):
        if callable(self.gcd):
            self.gcd = self.gcd()
        return self.gcd


# In the functions below, `get_gcd` is a function that returns the driver (see LazyDriver).
# Call it only when the plain request failed, as creating a driver is slow.

def search_dataset(get_gcd, dataset_name):
    url = PACKAGE_GET_URL + dataset_name
    try:
        response = requests.get(url, headers=HEADERS)
        response.raise_for_status()
        results = response.json()
        logging.info('GOT REQUESTS JSON %s', results)
        results = results['result']
    except Exception:
        logging.exception('Plain request to %s failed, trying with Chrome', url)
        results = get_gcd().json(url)
        logging.info('GOT GCD JSON %s', results)
        results = results['result']
    return results

def get_page(get_gcd, url, test):
    try:
        for i in range(3):
            response = requests.get(url, headers=HEADERS)
            if response.status_code == 200:
                break
            time.sleep(5)
        response.raise_for_status()
        page = response.text
        assert test(page), 'Unexpected content in %s' % url
    except Exception:
        logging.exception('Plain request to %s failed, trying with Chrome', url)
        driver = get_gcd().driver
        driver.get(url)
        page = driver.page_source
        assert test(page), 'Unexpected content in %s (with Chrome)' % url
    return pq(page)


def get_dataset_html(get_gcd, dataset_name):
    page = get_page(get_gcd, PACKAGE_PAGE_URL + dataset_name, lambda page: 'resource-item' in page)
    resources = page.find('#dataset-resources .resource-item')
    results = []
    for resource in resources:
        resource = pq(resource)
        resource_page = get_page(get_gcd, 'https://data.gov.il' + pq(resource.find('a.heading')).attr('href'), lambda page: 'module-content' in page)
        file_url = pq(resource_page.find('a.resource-url-analytics')).attr('href')
        if not file_url.startswith('https://'):
            file_url = 'https://data.gov.il' + file_url
        results.append(dict(
            name=pq(resource.find('a.heading')).attr('title'),
            url=file_url,
            # format=pq(resource.find('span.format-label')).text().lower(),
            # any_file=False
        ))

    return dict(resources=results)

def get_resource_by_id(dataset_id, resource_id, extension='csv'):
    url = f'https://data.gov.il/dataset/{dataset_id}/resource/{resource_id}/download/{resource_id}.{extension}'
    with tempfile.NamedTemporaryFile(mode='wb', delete=False, suffix=os.path.basename(url)) as downloaded:
        resp = requests.get(url, stream=True, headers=HEADERS)
        amount = 0
        for chunk in resp.iter_content(chunk_size=8192):
            if chunk:
                downloaded.write(chunk)
                amount += len(chunk)
        downloaded.close()
        data = open(downloaded.name, 'rb').read()
        if data[:5] == b'<html':
            print('DDD1')
            data = data.decode('utf-8')
            data = data.replace('<', '&lt;').replace('>', '&gt;')
            print('DDD', 'GOT HTML RESPONSE FOR URL %s: %s' % (url, data))
            logging.error('GOT HTML RESPONSE FOR URL %s: %r', url, data)
            raise ValueError()
        # logging.info('%s/%s -> %s %d bytes (%r...%r)',
        #              dataset_name, resource_name, downloaded.name,
        #              amount, data[:256], data[-256:])
        return url, downloaded.name

def get_resource(gcd, dataset_name, resource_name):
    # gcd can be a driver, or a function that creates one
    get_gcd = LazyDriver(gcd)
    try:
        dataset = search_dataset(get_gcd, dataset_name)
    except Exception:
        logging.exception('Failed to get dataset %s from the API, trying its web page', dataset_name)
        dataset = get_dataset_html(get_gcd, dataset_name)
    for resource in dataset['resources']:
        if resource['name'].strip() == resource_name:
            url = resource['url'].replace('//e.', '//')
            try:
                try:
                    with tempfile.NamedTemporaryFile(mode='wb', delete=False, suffix=os.path.basename(url)) as downloaded:
                        resp = requests.get(url, stream=True, headers=HEADERS)
                        resp.raise_for_status()
                        amount = 0
                        for chunk in resp.iter_content(chunk_size=8192):
                            if chunk:
                                downloaded.write(chunk)
                                amount += len(chunk)
                        downloaded.close()
                        data = open(downloaded.name, 'rb').read()
                        assert data[:5] != b'<html', 'Got an HTML page instead of a file'
                        # logging.info('%s/%s -> %s %d bytes (%r...%r)',
                        #              dataset_name, resource_name, downloaded.name,
                        #              amount, data[:256], data[-256:])
                        return url, downloaded.name
                except Exception:
                    logging.exception('Plain download of %s failed, trying with Chrome', url)
                    gcd = get_gcd()
                    if resource.get('any_file'):
                        return url, gcd.download(url, any_file=True, format='.' + resource['format'])
                    else:
                        return url, gcd.download(url)
            except AssertionError:
                logging.exception('Failed to download %s with Chrome', url)
                return url, None
    assert False, 'Failed to find resource for name %s: possibilities are %r' % (resource_name, [r['name'] for r in dataset['resources']])
