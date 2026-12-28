import logging

import pytest
import requests

from datapackage_pipelines_budgetkey.common import data_gov_il
from datapackage_pipelines_budgetkey.processors import data_gov_il_resource, data_gov_il_resources

API_URL = 'https://data.gov.il/api/3/action/package_show?id=ds'
DATASET_URL = 'https://data.gov.il/dataset/ds'
RESOURCE_URL = 'https://data.gov.il/dataset/ds/resource/1'
FILE_URL = 'https://data.gov.il/files/file.csv'
DATASET = {'success': True, 'result': {'resources': [
    {'name': 'my file ', 'url': 'https://e.data.gov.il/files/file.csv'},
]}}
PAGES = {
    DATASET_URL: '''<html><body><div id="dataset-resources"><div class="resource-item">
        <a class="heading" title="my file" href="/dataset/ds/resource/1">x</a></div></div></body></html>''',
    RESOURCE_URL: '''<html><body><div class="module-content">
        <a class="resource-url-analytics" href="/files/file.csv">x</a></div></body></html>''',
}


class FakeResponse(requests.Response):
    def __init__(self, status=200, content=b'', json=None):
        super().__init__()
        self.status_code = status
        self._content = content
        self._content_consumed = True
        self._json = json

    def json(self):
        if self._json is None:
            raise ValueError('not a json')
        return self._json


class FakeChrome:
    """Stands for both the google_chrome_driver object and its selenium driver"""

    def __init__(self, api_works=True):
        self.api_works = api_works
        self.driver = self
        self.calls = []

    def json(self, url):
        self.calls.append(('json', url))
        assert self.api_works, 'api is blocked'
        return DATASET

    def get(self, url):
        self.calls.append(('get', url))
        self.page_source = PAGES[url]

    def download(self, url, **_):
        self.calls.append(('download', url))
        return '/tmp/from-chrome.csv'


class Creator:
    """A function that creates a driver, and counts how many were created"""

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.created = []

    def __call__(self):
        self.created.append(FakeChrome(**self.kwargs))
        return self.created[-1]


@pytest.fixture
def site(monkeypatch):
    """The responses to plain requests, by url. Any other url gets an HTML 404 page"""
    responses = {}
    monkeypatch.setattr(data_gov_il.requests, 'get', lambda url, **_: responses.get(
        url, FakeResponse(404, b'<!DOCTYPE html><html>error</html>')))
    monkeypatch.setattr(data_gov_il.time, 'sleep', lambda s: None)
    return responses


def test_plain_requests_dont_create_a_driver(site):
    site[API_URL] = FakeResponse(json=DATASET)
    site[FILE_URL] = FakeResponse(content=b'a,b\n1,2\n')
    creator = Creator()
    url, path = data_gov_il.get_resource(creator, 'ds', 'my file')
    assert url == FILE_URL
    assert open(path).read() == 'a,b\n1,2\n'
    assert creator.created == []


def test_api_fallback_creates_one_driver_and_logs_the_error(site, caplog):
    creator = Creator()
    with caplog.at_level(logging.ERROR):
        assert data_gov_il.get_resource(creator, 'ds', 'my file') == (FILE_URL, '/tmp/from-chrome.csv')
    assert len(creator.created) == 1
    assert creator.created[0].calls == [('json', API_URL), ('download', FILE_URL)]
    assert '404 Client Error' in caplog.text


def test_page_fallback_uses_the_same_driver(site, caplog):
    creator = Creator(api_works=False)
    with caplog.at_level(logging.ERROR):
        assert data_gov_il.get_resource(creator, 'ds', 'my file') == (FILE_URL, '/tmp/from-chrome.csv')
    assert len(creator.created) == 1
    assert creator.created[0].calls == [
        ('json', API_URL), ('get', DATASET_URL), ('get', RESOURCE_URL), ('download', FILE_URL),
    ]
    assert 'api is blocked' in caplog.text


def test_an_existing_driver_also_works(site):
    chrome = FakeChrome()
    assert data_gov_il.get_resource(chrome, 'ds', 'my file') == (FILE_URL, '/tmp/from-chrome.csv')
    assert chrome.calls == [('json', API_URL), ('download', FILE_URL)]


@pytest.fixture
def processor(site, monkeypatch):
    creator = Creator()
    monkeypatch.setattr(data_gov_il_resource, 'get_gcd', data_gov_il.LazyDriver(creator))
    monkeypatch.setattr(data_gov_il_resource, 'load', lambda path, **_: None)
    return creator


PARAMETERS = {'dataset-name': 'ds', 'resource-name': 'my file'}


def test_processor_shares_one_driver_between_resources(processor):
    data_gov_il_resource.flow(PARAMETERS)
    data_gov_il_resource.flow(PARAMETERS)
    assert len(processor.created) == 1


def test_batch_processor_creates_a_driver_only_when_needed(processor, site):
    site[API_URL] = FakeResponse(json=DATASET)
    site[FILE_URL] = FakeResponse(content=b'a,b\n1,2\n')
    data_gov_il_resources.batch_flow({'batch': [PARAMETERS, PARAMETERS]})
    assert processor.created == []

    del site[FILE_URL]
    data_gov_il_resources.batch_flow({'batch': [PARAMETERS, PARAMETERS]})
    assert len(processor.created) == 1
