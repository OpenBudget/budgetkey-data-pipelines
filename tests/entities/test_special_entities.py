import html
import sqlite3

import dataflows as DF
import pytest
from pyquery import PyQuery as pq
from selenium.common.exceptions import NoSuchElementException, TimeoutException

from datapackage_pipelines_budgetkey.pipelines.entities.special import special_entities

ROW = dict(kind='municipality', name='Town', id='500000001', street='Street', house_number='1', city='City', zipcode='12345')


def process(*rows):
    return DF.Flow(special_entities.special_entities(iter(rows))).results()[0][0]


def test_hebrew_name_of_the_kind():
    assert process(ROW) == [dict(ROW, kind_he='רשות מקומית')]


def test_every_kind_that_is_scraped_has_a_hebrew_name():
    assert set(special_entities.SLUGS.values()) == set(special_entities.KINDS)


def test_unknown_kind_fails():
    with pytest.raises(Exception, match='other'):
        process(dict(ROW, kind='other'))


class Site:
    """The registry's site, and the browser that shows it. The results are pages of rows for each option"""

    FIRST_PAGE = '<input id="RadioBakasha1"><select id="DropdownlistSugYeshut">%s</select><input id="btnHipus">'

    def __init__(self, options, fail_first=0, fail_results=0, page_end=''):
        self.names = {str(i): name for i, name in enumerate(options, 10)}
        self.results = list(options.values())
        self.fail_first, self.fail_results, self.page_end = fail_first, fail_results, page_end
        self.selected = self.page = None
        self.visits, self.searches, self.sleeps, self.closed = 0, [], [], False

    @property
    def driver(self):
        return self

    def teardown(self):
        self.closed = True

    def get(self, url):
        assert url == 'https://www.misim.gov.il/mm_lelorasham/firstPage.aspx'
        self.visits += 1
        self.selected = self.page = None

    @property
    def page_source(self):
        if self.page is None:
            return self.FIRST_PAGE % ''.join('<option value="%s">%s</option>' % o for o in self.names.items())
        pages = self.results[int(self.selected) - 10]
        rows = ['<tr class="row1">%s</tr>' % ''.join('<td>%s</td>' % (html.escape(c) or '&nbsp;') for c in row)
                for row in pages[self.page]]
        has_next = self.page + 1 < len(pages)
        return '\n'.join(['<table id="dgReshima">'] + rows + ['<tr><td>a row with one cell</td></tr></table>'] +
                         ['<input id="btnHaba">'] * has_next + [self.page_end])

    def find_element(self, by, value):
        selector = '#' + value if by == 'id' else value
        if not pq('<div>%s</div>' % self.page_source)(selector):
            raise NoSuchElementException(value)
        return Element(self, value)

    def find_element_by_id(self, value):
        return self.find_element('id', value)

    def click(self, element):
        if element == 'btnHipus':
            self.searches.append(self.names[self.selected])
            self.page = 0
        elif element == 'btnHaba':
            self.page += 1

    def must_fail(self):
        name = 'fail_first' if self.page is None else 'fail_results'
        left = getattr(self, name)
        setattr(self, name, max(left - 1, 0))
        return left > 0


class Element:
    def __init__(self, site, name):
        self.site, self.name = site, name

    def click(self):
        self.site.click(self.name)


class Wait:
    def __init__(self, site, *_, **__):
        self.site = site

    def until(self, condition):
        try:
            if not self.site.must_fail():
                return condition(self.site)
        except NoSuchElementException:
            pass
        raise TimeoutException()


class Select:
    def __init__(self, element):
        assert element.name == 'DropdownlistSugYeshut'
        self.site = element.site

    def select_by_value(self, value):
        self.site.selected = value


class Actions:
    def __init__(self, site):
        self.element = None

    def move_to_element(self, element):
        self.element = element
        return self

    def move_to_element_with_offset(self, element, xoffset, yoffset):
        return self.move_to_element(element)

    def click(self):
        return self

    def perform(self):
        self.element.click()


@pytest.fixture
def browse(monkeypatch):
    """Replaces the browser and the waiting"""
    def use(*args, **kw):
        site = Site(*args, **kw)

        def chrome(wait):
            assert wait is False
            return site
        for name, fake in dict(google_chrome_driver=chrome, WebDriverWait=Wait, Select=Select, ActionChains=Actions).items():
            monkeypatch.setattr(special_entities, name, fake)
        monkeypatch.setattr(special_entities.time, 'sleep', site.sleeps.append)
        return site
    return use


TOWNS, FUNDS = 'רשויות מקומיות', 'קופות גמל'


def cells(id, name='Name'):
    return [name, id, 'Street', '1', 'City', '12345']


def test_scrape_kinds_and_pages(browse):
    site = browse({
        TOWNS: [[cells('500000001', 'A & "B"'), cells('500000002')], [cells('500000003')], [cells('500000004')]],
        'another kind': [[cells('500000009')]],
        FUNDS: [[cells('500000005'), ['Short', '500000006', '']]],
    })
    rows = list(special_entities.scrape())
    assert [(r['kind'], r['id']) for r in rows] == [
        ('municipality', '500000001'), ('municipality', '500000002'), ('municipality', '500000003'), ('municipality', '500000004'),
        ('provident_fund', '500000005'), ('provident_fund', '500000006')]
    assert rows[0] == dict(kind='municipality', name='A & "B"', id='500000001', street='Street', house_number='1', city='City',
                           zipcode='12345')
    assert rows[-1] == dict(kind='provident_fund', name='Short', id='500000006', street='')
    assert site.searches == [TOWNS, FUNDS]
    assert site.closed


def test_scrape_keeps_the_first_row_of_each_id(browse):
    browse({
        TOWNS: [[cells('500000001', 'first'), cells('500000001', 'same page')], [cells('500000001', 'next page'), cells('500000002')]],
        FUNDS: [[cells('500000002', 'another kind'), cells('500000003')]],
    })
    assert [(r['id'], r['name']) for r in special_entities.scrape()] == \
        [('500000001', 'first'), ('500000002', 'Name'), ('500000003', 'Name')]


def test_scrape_waits_an_hour_when_the_first_page_does_not_load(browse):
    site = browse({TOWNS: [[cells('500000001')]]}, fail_first=2)
    assert [r['id'] for r in special_entities.scrape()] == ['500000001']
    assert site.sleeps.count(3600) == 2
    assert site.visits == 4    # It's loaded again after each failure, and then once more for the only kind


def test_scrape_gives_up_when_the_first_page_never_loads(browse):
    site = browse({TOWNS: [[cells('500000001')]]}, fail_first=1000)
    with pytest.raises(RuntimeError, match='first page did not load in 6 tries'):
        list(special_entities.scrape())
    assert site.visits == 6
    assert site.sleeps == [3600] * 5
    assert site.closed


def test_scrape_gives_up_when_the_results_never_load(browse):
    site = browse({TOWNS: [[cells('500000001')]]}, fail_results=1000)
    with pytest.raises(RuntimeError, match='The results of %s did not load in 20 tries' % TOWNS):
        list(special_entities.scrape())
    assert site.searches == [TOWNS] * 20
    assert site.closed


def test_scrape_searches_again_when_the_results_do_not_load(browse):
    site = browse({TOWNS: [[cells('500000001')]], FUNDS: [[cells('500000002')]]}, fail_results=2)
    assert [r['id'] for r in special_entities.scrape()] == ['500000001', '500000002']
    assert site.searches == [TOWNS, TOWNS, TOWNS, FUNDS]
    assert site.visits == 5    # For the list of kinds, for each kind, and for each time that it failed


def test_scrape_stops_when_there_is_no_button_for_the_next_page(browse):
    site = browse({TOWNS: [[cells('500000001')]]}, page_end='<script>btnHaba</script>')
    assert [r['id'] for r in special_entities.scrape()] == ['500000001']
    assert site.closed


def test_read_options():
    page = '<option value="">All</option><option value="7"> Kind  A </option>\n<option value="12">B "x"</option>'
    assert special_entities.read_options(page) == {'7': 'Kind  A', '12': 'B "x"'}


def test_read_rows():
    page = """<td>not a row, as it's alone in its line</td>
        <tr><td align="right"> A &amp; B </td><td>500000001</td><td>&nbsp;</td><td></td><td>City</td><td>12345</td><td>extra</td></tr>
        <tr><td>Short</td><td>500000002</td></tr>"""
    assert list(special_entities.read_rows(page, 'gamach')) == [
        dict(kind='gamach', name='A & B', id='500000001', street='', house_number='', city='City', zipcode='12345'),
        dict(kind='gamach', name='Short', id='500000002')]


def test_flow_with_the_scraper(run_flow, browse):
    browse({TOWNS: [[cells('500000001')], [cells('500000002', 'Other')]], FUNDS: [[cells('500000003')]]})
    _, data, _, table = run_flow(special_entities, 'special_entities')
    assert data[1:] == ['municipality,Name,500000001,Street,1,City,12345,רשות מקומית',
                        'municipality,Other,500000002,Street,1,City,12345,רשות מקומית',
                        'provident_fund,Name,500000003,Street,1,City,12345,קופת גמל']
    assert [','.join(row) for row in table] == data[1:]


def test_a_scrape_that_fails_keeps_the_previous_data(run_flow, monkeypatch, tmp_path):
    monkeypatch.setattr(special_entities, 'scrape', lambda: iter([ROW]))
    _, data, _, table = run_flow(special_entities, 'special_entities')

    def failing():
        yield dict(ROW, id='500000002')
        raise IOError('The browser is gone')
    monkeypatch.setattr(special_entities, 'scrape', failing)
    with pytest.raises(Exception, match='The browser is gone'):
        run_flow(special_entities, 'special_entities')
    assert (tmp_path / 'out/data/special-entities.csv').read_text().splitlines() == data
    connection = sqlite3.connect(str(tmp_path / 'db.sqlite'))
    assert list(connection.execute('select * from special_entities')) == table


def test_flow(run_flow, monkeypatch):
    # An empty cell, and a row with fewer cells
    rows = [ROW, dict(ROW, id='500000002', street=''), dict(kind='gamach', name='Fund', id='500000003')]
    monkeypatch.setattr(special_entities, 'scrape', lambda: iter(rows))
    package, data, columns, table = run_flow(special_entities, 'special_entities')
    assert package['name'] == 'special-entities-registry'
    resource, = package['resources']
    assert (resource['name'], resource['path']) == ('special-entities', 'data/special-entities.csv')
    assert data == [
        'kind,name,id,street,house_number,city,zipcode,kind_he',
        'municipality,Town,500000001,Street,1,City,12345,רשות מקומית',
        'municipality,Town,500000002,,1,City,12345,רשות מקומית',
        'gamach,Fund,500000003,,,,,גמילות חסדים']
    assert columns == [(f, 'TEXT', False) for f in data[0].split(',')]
    assert table == [
        ('municipality', 'Town', '500000001', 'Street', '1', 'City', '12345', 'רשות מקומית'),
        ('municipality', 'Town', '500000002', None, '1', 'City', '12345', 'רשות מקומית'),
        ('gamach', 'Fund', '500000003', None, None, None, None, 'גמילות חסדים')]
