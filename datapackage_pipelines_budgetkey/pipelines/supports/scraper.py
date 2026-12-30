import dataflows as DF
import csv
import time
import logging
import os
from contextlib import contextmanager

from selenium.webdriver import Chrome
from selenium.webdriver.common.action_chains import ActionChains
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.chromium.remote_connection import ChromiumRemoteConnection
ChromiumRemoteConnection.set_timeout(300)

from datapackage_pipelines_budgetkey.common.google_chrome import google_chrome_driver


@contextmanager
def wrapper():
    logging.info('Creating new google_chrome_driver')
    gcd = google_chrome_driver(initial='http://example.com/')
    try:
        yield gcd
    finally:
        logging.info('Tearing down %r', gcd)
        gcd.teardown()


def get_chart(driver):
    # Switch to results page & iframe
    frame = WebDriverWait(driver, 121).until(
        EC.presence_of_element_located((By.ID, "openDocChildFrame"))
    )
    driver.switch_to.frame(frame)
    chart = WebDriverWait(driver, 60).until(
        # EC.presence_of_element_located((By.ID, "UIComp_27"))
        EC.presence_of_element_located((By.ID, "UIComp_0"))
    )
    return chart


def switch_to_results_page(driver: Chrome, previous_windows):
    # Windows of previous years stay open, so look for the one that was just opened
    results_wh = set(driver.window_handles) - set(previous_windows)
    assert len(results_wh) == 1, 'Expected one new results window, got %d' % len(results_wh)
    driver.switch_to.window(results_wh.pop())
    WebDriverWait(driver, 60).until(
        EC.presence_of_element_located((By.ID, "ivuFrm_page0ivu0"))
    )
    # Now select the iframe:
    frame = driver.find_element_by_id('ivuFrm_page0ivu0')
    driver.switch_to.frame(frame)
    frame = driver.find_element_by_id('isolatedWorkArea')
    driver.switch_to.frame(frame)
    frame = driver.find_element_by_id('openDocChildFrame')
    driver.switch_to.frame(frame)
    frame = driver.find_element_by_id('webiViewFrame')
    driver.switch_to.frame(frame)
    waitDlg = WebDriverWait(driver, 30).until(
        EC.presence_of_element_located((By.ID, "waitDlg"))
    )
    while waitDlg.value_of_css_property('display') != 'none':
        time.sleep(1)


def check_alert(driver):
    # The report shows its errors in this dialog. Don't just close it: the export
    # button works after that, but the exported file has only a header.
    for alert in driver.find_elements_by_id('alertDlg'):
        assert not alert.is_displayed(), 'The report shows an alert: %r' % alert.text


def check_results(filename, year):
    with open(filename, encoding='utf-8-sig') as f:
        first = next(csv.DictReader(f), None)
    assert first is not None, 'No rows in the results for %d' % year
    assert first.get('שנת בקשה') == str(year), 'Unexpected results for %d: %r' % (year, first)


def click_on_export(driver):
    export_button = WebDriverWait(driver, 30).until(
        EC.presence_of_element_located((By.ID, "IconImg__dhtmlLib_301"))
    )
    export_button.click()

    data_label = WebDriverWait(driver, 30).until(
        EC.presence_of_element_located((By.ID, "label_radioData"))
    )
    data_label.click()

    option = WebDriverWait(driver, 30).until(
        EC.presence_of_element_located((By.CSS_SELECTOR, "#cbCharDelimiter option:first-child"))
    )
    option.click()

    option = WebDriverWait(driver, 30).until(
        EC.presence_of_element_located((By.CSS_SELECTOR, "#cbColSep option:first-child"))
    )
    option.click()

    option = WebDriverWait(driver, 30).until(
        EC.presence_of_element_located((By.CSS_SELECTOR, "#cbCharset option:first-child"))
    )
    option.click()

    checkbox = WebDriverWait(driver, 30).until(
        EC.presence_of_element_located((By.CSS_SELECTOR, "#check_ckNewCharset"))
    )
    if checkbox.is_selected():
        checkbox.click()
    assert not checkbox.is_selected(), 'Failed to uncheck ckNewCharset'

    ok_button = driver.find_element_by_id('OK_BTN_idExportDlg')
    ok_button.click()


def get_results_for_column(driver, column):
    previous_windows = driver.window_handles
    column.click()
    time.sleep(60)
    switch_to_results_page(driver, previous_windows)
    check_alert(driver)
    click_on_export(driver)
    time.sleep(10)
    # driver.close()
    # driver.switch_to.window(charts_wh)


def scraper(gcd, selected_year):
    # Open main page
    driver: Chrome = gcd.driver
    # driver.get('https://www.tmichot.gov.il/IlgTmihotSite/shell.html?x-ua-compatible=Edge')
    # # driver.get('http://tmichot.gov.il/IlgTmihotSite/index.html?x-ua-compatible=Edge')
    # WebDriverWait(driver, 90).until(
    #     EC.presence_of_element_located((By.ID, "__cell0"))
    # )
    # WebDriverWait(driver, 30).until(
    #     EC.presence_of_element_located((By.ID, "idd1"))
    # )
    # # Click on 'דוחות'
    # frame = driver.find_element_by_id('idd1')
    # driver.switch_to.frame(frame)
    # time.sleep(10)
    # el = driver.find_element_by_id('__cell0')
    # ActionChains(driver).move_to_element(el)\
    #                     .move_to_element_with_offset(el, xoffset=10, yoffset=10)\
    #                     .move_to_element(el)\
    #                     .click()\
    #                     .perform()
    # driver.execute_script('''
    #     var bundle = sap.ui.getCore().getModel("i18n").getResourceBundle();
    #     $.ajax({url: bundle.getText("URLTokenGenerator"), dataType: 'text', async: false, 
    #             success: function(resp){window.location.href = bundle.getText("UrlBO") + resp;} });
    # ''')
    driver.get('https://merkava.mrp.gov.il/bo_dohot?doh=https://www.tmichot.gov.il/BOE/OpenDocument/opendoc/openDocument.jsp?iDocID=AeuXP4v4fllCg0wfVfr73Rk&sIDType=CUID&noDetailsPanel=true')
    time.sleep(60)
    # Switch to charts tab
    # charts_wh = set(driver.window_handles)
    # charts_wh.remove(main_wh)
    # charts_wh = charts_wh.pop()
    # time.sleep(15)
    # Click on all columns :)
    groups_selector = 'g.v-m-main g.v-datapoint[combination-column=true]'
    # rects_selector = groups_selector + ' rect'
    label_selector = 'g.v-m-main g.v-m-xAxis g.v-m-axisBody text'
    chart = get_chart(driver)
    groups = chart.find_elements_by_css_selector(groups_selector)
    # rects = chart.find_elements_by_css_selector(rects_selector)
    labels = chart.find_elements_by_css_selector(label_selector)
    first_label = chart.find_elements_by_css_selector(label_selector)[0]
    last_year = int(first_label.text)
    print('LAST YEAR', last_year)
    for i in range(100):
        year = last_year - i
        if year != selected_year:
            continue
        if i >= len(labels):
            break
        # filename = '/Users/adam/Dropbox (Personal)/hasadna/PublicFiles/supports/%d.csv' % year
        # driver.execute_script(
        #     "arguments[0].setAttribute('transform','translate(%d, 0)')" % (i * 30), groups[i]
        # )
        # driver.execute_script("arguments[0].setAttribute('height','50')", labels[i])
        get_results_for_column(driver, labels[i])
        logging.info('Completed %r, %r', year, gcd.list_downloads())
        break
    time.sleep(20)
    downloads = [f for f in gcd.list_downloads() if f]
    assert downloads, 'No file was exported for %d' % selected_year
    filename = gcd.download('https://next.obudget.org/datapackages/', outfile=downloads[0])
    check_results(filename, selected_year)
    return filename


def flow(parameters, *_):
    years = parameters['year']
    if isinstance(years, str):
        years = [int(y) for y in years.split(',')]
    else:
        years = [years]
    skip_if_exists = parameters.get('skip-if-exists')
    print('SKIP IF EXISTS?', skip_if_exists)
    needed_years = []
    for year in years:
        out_path = f'/var/datapackages/supports/yearly-{year}'
        if skip_if_exists:
            out_file = os.path.join(out_path, 'data', 'supports.csv')
            print('OUT FILE', out_file, 'EXISTS', os.path.exists(out_file))
            if os.path.exists(out_file):
                print('FILE SIZE', os.stat(out_file).st_size)
                if os.stat(out_file).st_size > 102400:
                    print('SKIPPING')
                    continue
        needed_years.append(year)

    if needed_years:
        with wrapper() as gcd:
            for year in years:
                out_path = f'/var/datapackages/supports/yearly-{year}'
                DF.Flow(
                    DF.load(scraper(gcd, year), format='csv', 
                            infer_strategy=DF.load.INFER_STRINGS,
                            cast_strategy=DF.load.CAST_DO_NOTHING),
                    DF.update_resource(None, **{'dpp:streaming': True, 'name': 'supports', 'path': 'data/supports.csv'}),
                    DF.dump_to_path(out_path)
                ).process()


if __name__ == '__main__':
    # logging.info(wrapper())
    # DF.Flow(
    #     flow(), DF.printer()
    # ).process()
    from selenium import webdriver
    class b:
        driver = webdriver.Chrome()
    scraper(b(), 2021)
