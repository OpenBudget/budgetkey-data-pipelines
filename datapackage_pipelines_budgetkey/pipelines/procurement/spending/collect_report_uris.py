# from itertools import chain

from datapackage_pipelines_budgetkey.common.cookie_monster import cookie_monster_get
import requests
import json
import time

from pyquery import PyQuery as pq
from pathlib import Path

import dataflows as DF

from datapackage_pipelines_budgetkey.common.google_chrome import google_chrome_driver


HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:153.0) Gecko/20100101 Firefox/153.0'
}


OFFICES_URL = 'https://www.gov.il/he/Departments/DynamicCollectors/repository-of-answers?skip=0'
FORM_SELECTOR = 'div[name=form]'


def offices_page_requests():
    return requests.get(OFFICES_URL, headers=HEADERS, timeout=60).text


def offices_page_chrome():
    gcd = google_chrome_driver(initial=OFFICES_URL, wait=False)
    try:
        return gcd.html(OFFICES_URL)
    finally:
        gcd.teardown()


def offices_page_saved():
    return Path(__file__).with_name('fallback-offices.html').read_text(encoding='utf-8')


def find_offices_form():
    for source in (offices_page_requests, offices_page_chrome, offices_page_saved):
        try:
            # Wrapped, as the saved page is the form element itself and find() only looks at descendants
            forms = pq('<div/>').append(pq(source())).find(FORM_SELECTOR)
            if len(forms) > 0:
                print(f'Using offices from {source.__name__}')
                return forms
            print(f'No offices form in {source.__name__}')
        except Exception as e:
            print(f'Failed to get offices from {source.__name__}: {e!r}')
    raise Exception('No forms found')


def get_offices():
    forms = find_offices_form()
    el = forms[0]
    cfg = el.attrib['ng-init']
    cfg = cfg.split('OfficeMultiChoiseValues": ')[1]
    cfg = cfg.split(']')[0]
    cfg += ']}'
    cfg = json.loads(cfg)
    cfg = cfg['Values']
    # assert cfg['Name'] == 'Office'
    # cfg = cfg['MultiChoiseValues']['Values']
    print(f'GOT {len(cfg)} offices')
    return dict(
        (c['Key'], c['Value'])
        for c in cfg
    )


def get_all():
    total = 100000
    skip = 0
    retries = 5
    while True:
        try:
            print('Getting offices...')
            offices = get_offices()
            break
        except Exception as e:
            print('Failed to get offices...', e)
            time.sleep(180)
            retries -= 1
        assert retries > 0
    while skip < total:
        payload = dict(
            DynamicTemplateID='8132e331-eb58-474d-abe2-085d3f08c400',
            QueryFilters=dict(
                skip=dict(
                    Query=skip
                ),
                Info=dict(Query='1')
            ),
            From=skip
        )
        for i in range(5):
            try:
                resp = requests.post('https://www.gov.il/he/api/DynamicCollector', json=payload, headers=HEADERS).json()
                break
            except Exception as e:
                print('Failed to get', str(e), payload)
                time.sleep(60)
        results = resp['Results']
        for r in results:
            base = r['UrlName']
            r = r['Data']
            if 'File' not in r:
                continue
            for f in r.pop('File'):
                f.update(r)
                if 'xls' not in f['FileName'].lower():
                    continue
                if 'Title' in f and f['Title']:
                    title = f['Title']
                    if 'Office' in f:
                        office = offices[f['Office'][0]]
                    else:
                        office = title.split('-')[-1].strip()
                    yield {
                        'report-url': f'https://www.gov.il/BlobFolder/dynamiccollectorresultitem/{base}/he/{f["FileName"]}',
                        'report-title': title,
                        'report-publisher': office,
                        'report-date': f.get('Date')
                    }
        skip += len(results)
        total = resp['TotalResults']


def flow(parameters, *_):
    return DF.Flow(
        get_all(),
        DF.set_type('report-date', type='date', format='%Y-%m-%dT%H:%M:%SZ'),
        DF.update_resource(-1, **parameters['target-resource']),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )


if __name__ == '__main__':
    DF.Flow(
        flow({'target-resource': {'name': 'boop'}}),
        DF.printer()
    ).process()
