import datetime
import json
from decimal import Decimal

import pytest

from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.processed import transactions as module
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.processed.transactions import (
    AMOUNTS, find_transactions)
from tests.budget.budget_changes_helpers import (
    CHANGE_FIELDS, read_package, read_table, run_flow, tables, write_package)

DATE = datetime.date(2020, 5, 6)


@pytest.fixture(autouse=True)
def cache(tmp_path, monkeypatch):
    path = tmp_path / 'transactions/cache.json'
    monkeypatch.setattr(module, 'CACHE', str(path))
    return path


def change(office, request, net, code=None, date=DATE, pending=False, **amounts):
    return dict(year=2020, leading_item=office, req_code=request, budget_code=code or '00%02d0101' % office,
                date=date, pending=pending, **{**dict.fromkeys(AMOUNTS, Decimal(0)), 'net_expense_diff': Decimal(net),
                                               **amounts})


def through_reserve(office, request, net, **kw):
    """A request that moves money between an office and the reserve"""
    return [change(office, request, net, **kw), change(office, request, -net, code='00470101', **kw)]


def transactions(*changes):
    """The transaction of each request, by office"""
    rows = list(find_transactions(changes))
    assert [list(row) for row in rows] == [['year', 'leading_item', 'req_code', 'transaction_id']] * len(rows)
    return {row['leading_item']: row['transaction_id'] for row in rows}


def test_a_request_without_the_reserve_is_a_transaction():
    assert transactions(change(20, 1, 5), change(20, 1, -5), change(4, 12, 7)) == {20: '2020/20-001', 4: '2020/04-012'}


def test_two_offices_with_opposite_amounts():
    # The id is of the office that got the money
    assert transactions(*through_reserve(20, 1, -5), *through_reserve(24, 2, 5), *through_reserve(30, 3, 8)) == {
        20: '2020/24-002', 24: '2020/24-002', 30: '2020/30-003'}


@pytest.mark.parametrize('size', [2, 3, 6])
def test_up_to_six_offices(size):
    assert transactions(
        *through_reserve(10, 1, 1 - size),
        *[c for i in range(1, size) for c in through_reserve(10 + i, 1, 1)],
    ) == {10 + i: '2020/11-001' for i in range(size)}


def test_seven_offices_are_not_searched(cache):
    amounts = [-63, 1, 2, 4, 8, 16, 32]
    found = transactions(*[c for i, net in enumerate(amounts) for c in through_reserve(10 + i, 1, net)])
    assert len(set(found.values())) == 7


def test_the_smallest_group_is_first():
    assert transactions(*through_reserve(10, 1, -5), *through_reserve(11, 1, 2), *through_reserve(12, 1, 3),
                        *through_reserve(13, 1, 5)) == {
        10: '2020/13-001', 13: '2020/13-001', 11: '2020/11-001', 12: '2020/12-001'}


@pytest.mark.parametrize('other', [
    dict(date=DATE + datetime.timedelta(1)),
    dict(date=None),
    dict(date=None, pending=True),
])
def test_requests_of_different_dates_are_separate(other):
    assert transactions(*through_reserve(20, 1, -5), *through_reserve(24, 2, 5, **other)) == {
        20: '2020/20-001', 24: '2020/24-002'}


def test_requests_without_a_date():
    def pair(pending):
        return transactions(*through_reserve(20, 1, -5, date=None, pending=pending),
                            *through_reserve(24, 2, 5, date=None, pending=pending))
    assert pair(True) == {20: '2020/24-002', 24: '2020/24-002'}
    assert pair(False) == {20: '2020/20-001', 24: '2020/24-002'}


def test_all_the_amounts_have_to_match():
    assert len(set(transactions(*through_reserve(20, 1, -5), change(24, 2, 5),
                                change(24, 2, -5, code='00470101', personnel_max_diff=Decimal(1))).values())) == 2


def test_requests_of_the_same_office_are_not_matched():
    rows = list(find_transactions(through_reserve(20, 1, -5) + through_reserve(20, 2, 5)))
    assert {row['transaction_id'] for row in rows} == {'2020/20-001', '2020/20-002'}


def test_the_id_is_the_first_one_when_no_office_got_money():
    def no_gain(office, net):
        return [change(office, 1, 0), change(office, 1, net, code='00470101')]
    assert set(transactions(*no_gain(24, 5), *no_gain(20, -5)).values()) == {'2020/20-001'}


def test_requests_of_the_reserve_itself_have_no_transaction():
    assert transactions(change(47, 1, 5), change(20, 1, 5)) == {20: '2020/20-001'}


def test_the_groups_that_were_found_are_kept(cache, monkeypatch):
    first = through_reserve(20, 1, -5) + through_reserve(24, 2, 5) + through_reserve(30, 3, 8)
    found = transactions(*first)
    saved = json.loads(cache.read_text())
    assert [sorted(group) for group in saved['2020-05-06']] == [['2020/20-001', '2020/24-002'], ['2020/30-003']]

    # A request that was added later, and could also be paired with 20, doesn't change the group
    later = through_reserve(22, 1, 5) + first
    assert transactions(*later) == {**found, 22: '2020/22-001'}
    assert len(json.loads(cache.read_text())['2020-05-06']) == 3

    # Nothing new, so nothing is saved
    monkeypatch.setattr(module, 'save_cache', None)
    assert transactions(*later) == {**found, 22: '2020/22-001'}


def test_a_group_with_a_request_that_is_gone_is_searched_again(cache):
    cache.parent.mkdir()
    cache.write_text(json.dumps({'2020-05-06': [['2020/20-001', '2020/99-001']]}))
    assert set(transactions(*through_reserve(20, 1, -5), *through_reserve(24, 2, 5)).values()) == {'2020/24-002'}


def test_flow_of_transactions(tmp_path, monkeypatch, cache):
    url = 'sqlite:///%s/db.sqlite' % tmp_path
    monkeypatch.setenv('DATAFLOWS_DB_ENGINE', url)
    monkeypatch.setattr(module, 'INPUT', write_package(
        tmp_path / 'in', 'national-budget-changes', CHANGE_FIELDS,
        [change(30, 3, 9)] + through_reserve(20, 1, -5) + through_reserve(24, 2, 5)))
    monkeypatch.setattr(module, 'OUTPUT', str(tmp_path / 'out'))
    run_flow(module)
    package, resource, rows = read_package(tmp_path / 'out')

    assert (package['name'], package['title']) == ('national-budget-changes-transactions', 'National Budget (Transactions)')
    assert (resource['name'], resource['path']) == ('transactions', 'data/national-budget-changes.csv')
    fields = {f['name']: f for f in resource['schema']['fields']}
    assert list(fields) == ['year', 'leading_item', 'req_code', 'transaction_id']
    assert fields['transaction_id']['es:keyword'] is True
    assert sorted(tuple(row.values()) for row in rows) == [
        ('2020', '20', '1', '2020/24-002'), ('2020', '24', '2', '2020/24-002'), ('2020', '30', '3', '2020/30-003')]
    table, _ = read_table(url, 'raw_budget_changes_transactions')
    assert tables(url) == ['raw_budget_changes_transactions']
    assert [{k: str(v) for k, v in row.items()} for row in table] == rows
    assert cache.exists()
