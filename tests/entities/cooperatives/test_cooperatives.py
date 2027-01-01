from datapackage_pipelines_budgetkey.pipelines.entities.cooperatives import cooperatives_scraper
from datapackage_pipelines_budgetkey.pipelines.entities.cooperatives.cooperatives_scraper import CooperativesScraper
import os, json, datetime
import dataflows as DF
import pytest
from tests.helpers import assert_doc_conforms_to_schema


class MockCooperativesScraper(CooperativesScraper):

    def requests_get(self, url):
        if url == "https://govapps.economy.gov.il/CooperativeSocieties/api/Agudot/SearchData?N_AGUDA=&C_STATUS_MISHPATI=&C_YESHUV=&C_SUG=&SHEM_AGUDA=&FromRowNum=1&quantity=15":
            filename = "GetAgudotInfo_1.json"
        else:
            raise Exception("unknown url: {}".format(url))
        filename = os.path.join(os.path.dirname(__file__), filename)
        if not os.path.exists(filename):
            with open(filename, 'w') as f:
                data = super(MockCooperativesScraper, self).requests_get(url)
                json.dump(data, f)
        with open(filename) as f:
            return json.loads(json.load(f))


def test_cooperatives():
    scraper = MockCooperativesScraper()
    resource_descriptor = scraper.get_resource_descriptor("cooperatives")
    cooperative = next(scraper.get_cooperatives())
    assert_doc_conforms_to_schema(cooperative, resource_descriptor["schema"])
    assert cooperative == {'address': 'השבעה 77 צפת 1323530 ת.ד: ת.ד. 5423',
                           'cooperative_registration_date': '19/10/2021',
                           'id': '570066829',
                           'inspector': 'טל מור',
                           'legal_status': 'פעילה - מאושרת',
                           'mailing_address': None,
                           'municipality_id': 8000,
                           'name': 'ליובאוויטש אגודה שיתופית בע"מ',
                           'phone': None,
                           'primary_type': 'שרותים',
                           'primary_type_id': 10,
                         }


class PagesCooperativesScraper(CooperativesScraper):

    def __init__(self, count):
        self.count = count
        self.requested = []

    def requests_get(self, url):
        first = int(url.split('FromRowNum=')[1].split('&')[0])
        self.requested.append(first)
        return [dict(Identity=str(570000000 + i)) for i in range(first, min(first + 15, self.count + 1))]


def test_all_the_pages_are_returned():
    # The last page is short, full or empty
    for count, requested in ((32, [1, 16, 31]), (30, [1, 16, 31]), (3, [1]), (0, [1])):
        scraper = PagesCooperativesScraper(count)
        ids = [cooperative['id'] for cooperative in scraper.get_cooperatives()]
        assert ids == [str(570000000 + i) for i in range(1, count + 1)]
        assert scraper.requested == requested


class RecordsCooperativesScraper(CooperativesScraper):

    records = []

    def requests_get(self, url):
        return [dict(record) for record in self.records]


def process(*records):
    scraper = RecordsCooperativesScraper()
    scraper.records = records
    return DF.Flow(cooperatives_scraper.cooperatives(scraper)).results()[0][0]


def test_types_and_missing_values():
    first, second = process(
        dict(Identity='570000001', Name=' Name ', RegistrationDate='02/01/1950', TownId=70, PrimaryTypeId='5', Phone=''),
        dict(Identity='570000002', TownId=0),
    )
    assert first['name'] == 'Name'
    assert first['cooperative_registration_date'] == datetime.datetime(1950, 1, 2)
    assert (first['municipality_id'], first['primary_type_id'], first['phone']) == (70, 5, None)
    assert second.pop('id') == '570000002'
    assert set(second.values()) == {None}


def test_records_without_a_valid_id_are_dropped():
    rows = process(*[dict(Identity=i, Name=n) for i, n in (
        ('570000001', 'first'), ('570000001', 'again'), (None, 'x'), ('', 'x'), ('5700', 'x'), (570000002, 'x'))])
    assert [r['name'] for r in rows] == ['first']


def test_values_of_the_wrong_type_fail():
    for record in (dict(RegistrationDate='1950-01-02'), dict(TownId='Town'), dict(Phone=5)):
        with pytest.raises(Exception, match='ROW'):
            process(dict(record, Identity='570000001'))


def test_flow(run_flow, monkeypatch):
    monkeypatch.setattr(cooperatives_scraper, 'CooperativesScraper', RecordsCooperativesScraper)
    monkeypatch.setattr(RecordsCooperativesScraper, 'records',
                        [dict(Identity='570000001', Name='Name', RegistrationDate='02/01/1950', TownId=70)])
    package, data, columns, table = run_flow(cooperatives_scraper, 'cooperatives')
    assert package['name'] == 'entities-cooperatives'
    resource, = package['resources']
    assert (resource['name'], resource['path'], resource['schema']['primaryKey']) == ('cooperatives', 'cooperatives.csv', ['id'])
    assert resource['schema']['fields'][2] ==         {'name': 'cooperative_registration_date', 'type': 'datetime', 'format': '%Y-%m-%d %H:%M:%S'}
    assert data == [
        'id,name,cooperative_registration_date,phone,primary_type_id,primary_type,legal_status,municipality_id,inspector,address,mailing_address',
        '570000001,Name,1950-01-02 00:00:00,,,,,70,,,']
    types = dict(cooperative_registration_date='DATETIME', primary_type_id='INTEGER', municipality_id='INTEGER')
    assert columns == [(f, types.get(f, 'TEXT'), f == 'id') for f in data[0].split(',')]
    assert table == [('570000001', 'Name', '1950-01-02 00:00:00.000000', None, None, None, None, 70, None, None, None)]


def test_requests_get(monkeypatch):
    requested = []

    class Response:
        status = 200

        def raise_for_status(self):
            if self.status != 200:
                raise IOError('status %d' % self.status)

        def json(self):    # The API returns JSON inside a JSON string
            return json.dumps([dict(Identity='570000001')])

    def get(url, headers):
        requested.append((url, headers))
        return Response()

    monkeypatch.setattr(cooperatives_scraper.requests, 'get', get)
    assert CooperativesScraper().requests_get('http://example.com/') == [dict(Identity='570000001')]
    assert requested == [('http://example.com/', {'Content-type': 'application/json'})]
    monkeypatch.setattr(Response, 'status', 500)
    with pytest.raises(IOError, match='500'):
        CooperativesScraper().requests_get('http://example.com/')


def test_limited_number_of_records(monkeypatch):
    monkeypatch.setenv('OVERRIDE_COOPERATIVES_MAX_RESULTS', '20')
    scraper = PagesCooperativesScraper(100)
    assert len(list(scraper.get_cooperatives())) == 30
    assert scraper.requested == [1, 16, 31]


def test_stops_after_the_largest_number_of_pages():
    scraper = RecordsCooperativesScraper()
    scraper.records = [dict(Identity='short')] * 15
    requested = []
    get = scraper.requests_get
    scraper.requests_get = lambda url: requested.append(url) or get(url)
    assert list(scraper.get_cooperatives()) == []
    assert len(requested) == 6667
    assert 'FromRowNum=99991&' in requested[-1]


def test_parse_date():
    assert CooperativesScraper().parse_date('02/01/1950 10:20:30') == datetime.datetime(1950, 1, 2, 10, 20, 30)
