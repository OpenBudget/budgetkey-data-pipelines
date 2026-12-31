import pytest

from datapackage_pipelines_budgetkey.pipelines.supports import scraper

HEADER = '"שנת בקשה","משרד","סה""כ"\n'


class FakeElement:
    def __init__(self, displayed, text=''):
        self.displayed = displayed
        self.text = text

    def is_displayed(self):
        return self.displayed


class FakeDriver:
    def __init__(self, alerts):
        self.alerts = alerts

    def find_elements_by_id(self, id):
        return self.alerts if id == 'alertDlg' else []


def results_file(tmp_path, content):
    path = tmp_path / 'results.csv'
    path.write_text(content, encoding='utf-8')
    return str(path)


def test_alert_fails_with_its_text():
    with pytest.raises(AssertionError, match='Failed to connect to the OLAP source'):
        scraper.check_alert(FakeDriver([FakeElement(True, 'Failed to connect to the OLAP source.')]))


@pytest.mark.parametrize('alerts', [[], [FakeElement(False)]])
def test_no_visible_alert(alerts):
    scraper.check_alert(FakeDriver(alerts))


def test_results_with_rows(tmp_path):
    scraper.check_results(results_file(tmp_path, HEADER + '"2025","משרד","1"\n'), 2025)


@pytest.mark.parametrize('content', [
    '',
    HEADER,  # what the site exports when the report failed to load its data
    HEADER + '"2024","משרד","1"\n',
    '<html>\n<body>\n</body>\n</html>\n',
])
def test_bad_results_fail(tmp_path, content):
    with pytest.raises(AssertionError):
        scraper.check_results(results_file(tmp_path, content), 2025)


class FakeWindows:
    def __init__(self, handles, current):
        self.window_handles = handles
        self.current_window_handle = current
        self.switched = []
        self.switch_to = self

    def window(self, handle):
        self.switched.append(handle)
        raise StopIteration


def test_switches_to_the_new_window():
    # In the second year, the first year's windows are still open
    driver = FakeWindows(['dashboard', 'first-results', 'second-results'], 'first-results')
    with pytest.raises(StopIteration):
        scraper.switch_to_results_page(driver, ['dashboard', 'first-results'])
    assert driver.switched == ['second-results']


def test_no_new_window_fails():
    with pytest.raises(AssertionError, match='one new results window'):
        scraper.switch_to_results_page(FakeWindows(['dashboard'], 'dashboard'), ['dashboard'])
