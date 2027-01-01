"""Public bodies that have no registry of their own, from the site of the Tax Authority. It's read with a browser"""
import re
import time
import logging

import dataflows as DF
from pyquery import PyQuery as pq
from selenium.common.exceptions import TimeoutException, NoSuchElementException
from selenium.webdriver import ActionChains
from selenium.webdriver.common.by import By
from selenium.webdriver.remote.remote_connection import LOGGER
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import Select, WebDriverWait

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic
from datapackage_pipelines_budgetkey.common.google_chrome import google_chrome_driver

LOGGER.setLevel(logging.WARNING)

URL = 'https://www.misim.gov.il/mm_lelorasham/firstPage.aspx'
OUTPUT = '/var/datapackages/entities/special'

FIRST_PAGE_TRIES = 6    # With an hour between them
RESULTS_TRIES = 20      # For each kind

# The kinds, by their names on the site
SLUGS = {"תאגידי האזור  (יו''ש )": 'west_bank_corporation',
         'איגודי ערים': 'conurbation',
         'איגודים מקצועיים': 'professional_association',
         'גופים ע"פ דין': 'law_mandated_organization',
         'הקדש בית דין דתי': 'religious_court_sacred_property',
         'וועדים מקומיים בישובים': 'local_community_committee',
         'ועדות מקומיות לתכנון': 'local_planning_committee',
         'ועדי בתים': 'house_committee',
         'חברות חוץ לא רשומות': 'foreign_company',
         'משרדי ממשלה': 'government_office',
         'נציגויות זרות': 'foreign_representative',
         'קופות גמל': 'provident_fund',
         'רובעים עירוניים': 'municipal_precinct',
         'רשויות מקומיות': 'municipality',
         'רשויות ניקוז': 'drainage_authority',
         'רשימות לרשויות המקומיות': 'municipal_parties',
         'שירותי בריאות': 'health_service',
         'שירותי דת': 'religion_service',
         'גמילות חסדים  (גמח )': 'gamach'}

KINDS = {'conurbation': 'איגוד ערים',
         'drainage_authority': 'רשות ניקוז',
         'foreign_company': 'חברת חוץ',
         'foreign_representative': 'נציגות זרה',
         'gamach': 'גמילות חסדים',
         'government_office': 'משרד ממשלתי',
         'health_service': 'שירות בריאות',
         'house_committee': 'ועד בית',
         'law_mandated_organization': 'תאגיד סטטוטורי',
         'local_community_committee': 'ועד מקומי בישוב',
         'local_planning_committee': 'ועדה מקומית לתכנון',
         'municipal_parties': 'רשימה לרשות מקומית',
         'municipal_precinct': 'רובע עירוני',
         'municipality': 'רשות מקומית',
         'professional_association': 'איגוד מקצועי',
         'provident_fund': 'קופת גמל',
         'religion_service': 'שירות דת',
         'religious_court_sacred_property': 'הקדש בית דין דתי',
         'west_bank_corporation': "תאגיד יו״ש"}

HEADERS = ['kind', 'name', 'id', 'street', 'house_number', 'city', 'zipcode']


def read_options(page):
    """The kinds that can be searched: {value: name}"""
    return {k.strip(): v.strip() for k, v in re.findall(r'<option value="(\d+)">([^<]+)</option>', page)}


def read_rows(page, kind):
    for line in page.split('\n'):
        for cells in re.findall('(<td.+</td>)', line):
            values = [pq(x).text() for x in pq(cells).find('td')]
            if values:    # There are none when it's a single cell, which isn't a row of results
                yield dict(zip(HEADERS, [kind] + values))


def click(driver, element):
    ActionChains(driver).move_to_element(element)\
                        .move_to_element_with_offset(element, xoffset=10, yoffset=10)\
                        .click()\
                        .perform()
    time.sleep(3)


def open_first_page(driver):
    for i in range(FIRST_PAGE_TRIES):
        if i:
            logging.warning('The first page did not load, trying again in an hour')
            time.sleep(3600)
        driver.get(URL)
        try:
            WebDriverWait(driver, 10).until(EC.presence_of_element_located((By.ID, 'RadioBakasha1'))).click()
            time.sleep(3)
            return
        except TimeoutException:
            pass
    raise RuntimeError('The first page did not load in %d tries: %s' % (FIRST_PAGE_TRIES, URL))


def search(driver, value):
    open_first_page(driver)
    Select(driver.find_element_by_id('DropdownlistSugYeshut')).select_by_value(value)
    time.sleep(3)
    click(driver, driver.find_element_by_id('btnHipus'))


def result_pages(driver, value, name):
    """The pages of one kind. When a page doesn't load it starts again from the first, so pages can repeat"""
    search(driver, value)
    failures = 0
    while True:
        try:
            WebDriverWait(driver, 60, poll_frequency=5).until(
                EC.presence_of_element_located((By.CSS_SELECTOR, '#dgReshima tr.row1'))
            )
        except TimeoutException:
            failures += 1
            if failures == RESULTS_TRIES:
                raise RuntimeError('The results of %s did not load in %d tries' % (name, RESULTS_TRIES))
            logging.warning('The results of %s did not load, searching again', name)
            time.sleep(10)
            search(driver, value)
            continue

        page = driver.page_source
        yield page
        if 'btnHaba' not in page:
            return
        try:
            button = driver.find_element_by_id('btnHaba')
        except NoSuchElementException:
            return
        click(driver, button)


def scrape():
    chrome = google_chrome_driver(wait=False)
    try:
        driver = chrome.driver
        open_first_page(driver)
        ids = set()
        for value, name in read_options(driver.page_source).items():
            if name not in SLUGS:
                logging.warning('SKIPPING option #%s (%s)', value, name)
                continue
            before = len(ids)
            for page in result_pages(driver, value, name):
                for row in read_rows(page, SLUGS[name]):
                    if row['id'] not in ids:
                        ids.add(row['id'])
                        yield row
            logging.info('%s: %d rows', name, len(ids) - before)
    finally:
        chrome.teardown()


def special_entities(rows):
    package = dict(resources=[dict(
        name='special-entities',
        path='data/special-entities.csv',
        schema=dict(fields=[dict(name=h, type='string') for h in HEADERS]),
    )])
    return DF.Flow(
        DF.load((package, [rows])),
        DF.add_field('kind_he', 'string', lambda row: KINDS[row['kind']]),
    )


def flow(*_):
    return DF.Flow(
        special_entities(scrape()),
        DF.update_package(name='special-entities-registry', title='מרשם ישויות ללא רשם בחוק'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic({'special_entities': {'resource-name': 'special-entities'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
