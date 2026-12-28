"""Runs the Guidestar scraper with saved API responses instead of the network.

The tests run the scraper in a separate process, so it can't be mocked from the test itself.
Only `requests` is replaced: the code of the API client and of the scraper is the real one.
"""
import json
import os
import runpy
from unittest import mock

BASE = 'https://www.guidestar.org.il/services/apexrest/api'
RESPONSES = os.path.join(os.path.dirname(__file__), 'api_responses')
SESSION_ID = 'test-session'


def response(data):
    return mock.Mock(status_code=200, json=lambda: data)


def post(url, json=None, **_):
    assert url == BASE + '/login', 'unexpected url: ' + url
    assert json == dict(username=os.environ['GUIDESTAR_USERNAME'], password=os.environ['GUIDESTAR_PASSWORD'])
    return response(dict(sessionId=SESSION_ID))


def get(url, headers=None, **_):
    path, association_id = url.rsplit('/', 1)
    assert path == BASE + '/organizations', 'unexpected url: ' + url
    assert headers == dict(Authorization='Bearer ' + SESSION_ID)
    with open(os.path.join(RESPONSES, association_id + '.json'), encoding='utf-8') as f:
        return response(json.load(f))


if __name__ == '__main__':
    with mock.patch('requests.post', post), mock.patch('requests.get', get):
        runpy.run_module('datapackage_pipelines_budgetkey.pipelines.entities.associations.guidestar.scraper',
                         run_name='__main__')
