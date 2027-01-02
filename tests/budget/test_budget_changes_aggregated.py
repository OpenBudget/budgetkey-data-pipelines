import datetime
import json
from decimal import Decimal

import dataflows as DF
import pytest

from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.processed import (
    ai_describe_changes, national_budget_changes_aggregated)
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.processed.ai_describe_changes import (
    explain, get_prompt)
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.processed.national_budget_changes_aggregated \
    import change_details, group_by_transaction, score, summary
from tests.budget.budget_changes_helpers import (
    AMOUNTS, CHANGE_FIELDS, read_package, read_table, run_flow, tables, write_package)


KEY = dict(year='integer', leading_item='integer', req_code='integer')


def amounts(*values):
    return dict(zip(AMOUNTS, [Decimal(str(value)) for value in values] + [Decimal(0)] * 5))


# score

@pytest.mark.parametrize('values,year,expected', [
    ((5000, -3000, 2000, 1000), 2026, 11),
    ((5000, -3000, 2000, 1000), 2025, 5.5),     # Half for each year
    ((5000, -3000, 2000, 1000), 2027, 5.5),
    ((0, 0, 0, 0, 2), 2026, 20),                # Two person years
    ((500,), 2026, 1),                          # At least 1
])
def test_score(values, year, expected):
    assert float(score(dict(amounts(*values), year=year), 2026)) == pytest.approx(expected)


def test_score_with_missing_amounts():
    assert score(dict(dict.fromkeys(AMOUNTS), year=2026), 2026) == 1


# summary

def test_summary_of_each_office():
    def item(code, *values):
        return dict(amounts(*values), budget_code_title=code + ':שם')
    row = dict(year=2026, req_title=['בקשה', 'אחרת'], change_title=['שינוי'], change_list=[
        item('00200101', 5, 1), item('00240101', -30, 0, 10), item('00200102', 2, 0, 0, 1), item('00300101', 0)])
    assert summary(row, {(2026, '0020'): 'חינוך', (2025, '0024'): 'בריאות'}) == {
        'title': 'בקשה', 'kind': 'שינוי',
        'from': [['0024', -20, '0024'], ['0030', 0, '0030']],     # 2025 has the name, and 2026 doesn't
        'to': [['0020', 9, 'חינוך'], ['0030', 0, '0030']],
    }


# The AI's explanations

DETAILS = dict(amounts(1000, 0, 0, 25, 1.5), leading_item=20, req_code=7, budget_code_title='00200102:תכנית: א')


def test_the_details_are_in_alphabetical_order():
    # Another order would change the prompt, and then all the saved answers are lost
    details = change_details(DETAILS)
    assert list(details) == sorted(details)
    assert details == dict(amounts(1000, 0, 0, 25, 1.5), change_id='20-007', budget_code_title='00200102:תכנית: א')


def request(**kw):
    return dict(dict(year=2026, explanation='הסבר הבקשה', change_list=[change_details(DETAILS)], summary={
        'from': [['0024', -5, 'בריאות']], 'kind': 'שינוי', 'title': 'בקשה', 'to': [['0020', 5, 'חינוך']]}), **kw)


def test_prompt():
    prompt = get_prompt(request(), change_details(DETAILS))
    assert '''The details of the budget change request are:
Request Title: בקשה
Change Kind: שינוי
From:
- בריאות (24)
To:
- חינוך (20)

The explanatory notes that were provided with the request are:
הסבר הבקשה

The details of the change itself are:
- CODE: 200102 (might also appear as 20-01-02)
- TITLE: תכנית: א
- Commitment limit diff.: 25
- Net expense diff.: 1000
- Personnel max diff.: 1.5

Please provide:
''' in prompt


def test_prompt_without_offices_and_notes():
    prompt = get_prompt(request(explanation=None, summary={'from': [], 'to': [], 'title': 'ב', 'kind': 'ש'}),
                        change_details(DETAILS))
    assert 'From:' not in prompt and 'To:' not in prompt and 'explanatory notes that were' not in prompt


@pytest.fixture
def ai(monkeypatch):
    """Set `answers` to what it returns for each budget code. An exception is raised"""
    answers, prompts = {}, []

    def complete(prompt, structured):
        assert structured
        prompts.append(prompt)
        answer = next(answer for code, answer in answers.items() if '- CODE: %s ' % code in prompt)
        if isinstance(answer, Exception):
            raise answer
        return len(prompts) % 2 == 0, answer
    monkeypatch.setattr(ai_describe_changes, 'complete', complete)
    complete.answers, complete.prompts = answers, prompts
    return complete


def test_explanations_of_the_changes(ai, capsys):
    def item(code):
        return change_details(dict(DETAILS, budget_code_title='00%s:שם' % code))
    ai.answers.update({
        '200101': dict(explanation='למה', description='הסבר הבקשה'),
        '200102': dict(explanation='למה 2', description='UNAVAILABLE'),
        '200103': dict(explanation='למה 3'),
        '200104': RuntimeError('no answer'),
        '200105': dict(explanation='למה 5', description='לא מופיע במקור'),
    })
    row, = explain()([request(change_list=[item(code) for code in ai.answers])])
    assert [(c.get('ai_change_explanation'), c.get('ai_budget_item_description')) for c in row['change_list']] == [
        ('למה', 'הסבר הבקשה'), ('למה 2', ''), ('למה 3', ''), (None, None), ('למה 5', 'לא מופיע במקור')]
    assert [c['budget_code_title'] for c in row['change_list']] == ['00%s:שם' % code for code in ai.answers]
    assert all(list(c) == sorted(c) for c in row['change_list'])
    out = capsys.readouterr().out
    assert 'ERROR: no answer' in out and 'ROUGE DESCRIPTION: לא מופיע במקור' in out
    assert out.endswith('TOTAL: 1\nHITS: 1\nMISSES: 3\nERRORS: 1\nSKIPPED: 0\n')


def test_only_the_first_errors_are_printed(ai, capsys):
    ai.answers['200102'] = RuntimeError('no answer')
    list(explain()([request(change_list=[change_details(DETAILS)] * 51)]))
    out = capsys.readouterr().out
    assert out.count('ERROR: no answer') == 50 and 'ERRORS: 51\n' in out


def test_old_changes_are_not_explained(ai):
    old, empty = request(year=2019), request(change_list=[])
    assert list(explain()([old, empty])) == [request(year=2019), request(change_list=[])]
    assert ai.prompts == []


def change(office, code, title, *values, **kw):
    return dict(dict(year=2026, leading_item=office, req_code=1, req_title='בקשה %d' % office, change_code=2,
                     change_title='שינוי', change_type_id=3, change_type_name='סוג', committee_id=4, budget_code=code,
                     budget_title=title, pending=False, date=datetime.date(2026, 5, 6), **amounts(*values)), **kw)


def test_a_transaction_is_pending_if_one_of_its_changes_is():
    def resource(name, types, *rows):
        return DF.Flow([dict(dict.fromkeys(types), **row) for row in rows], DF.update_resource(-1, name=name),
                       *[DF.set_type(field, type=type) for field, type in types.items()])
    rows, _, _ = DF.Flow(
        resource('explanations', dict(KEY, explanation='string'), dict(year=1, leading_item=1, req_code=1)),
        resource('transactions', dict(KEY, transaction_id='string'),
                 *[dict(year=2026, leading_item=office, req_code=1, transaction_id='a') for office in (20, 24, 30)]),
        resource('national-budget-changes', CHANGE_FIELDS,
                 *[change(office, '00%d0101' % office, 'א', 1, pending=office == 24) for office in (20, 24, 30)]),
        group_by_transaction(),
    ).results()
    row, = rows[0]
    assert (row['is_pending'], sorted(row['pending']), row['amount']) == (True, [False, True], 3)


# The whole flow

@pytest.fixture
def folder(tmp_path, monkeypatch, ai):
    inputs = dict(
        EXPLANATIONS=('explanations', dict(KEY, explanation='string'), [
            dict(year=2026, leading_item=20, req_code=1, explanation='הסבר'),
            dict(year=2026, leading_item=99, req_code=1, explanation='של בקשה אחרת')]),
        TRANSACTIONS=('transactions', dict(KEY, transaction_id='string'), [
            dict(year=2026, leading_item=20, req_code=1, transaction_id='2026/20-001'),
            dict(year=2026, leading_item=24, req_code=1, transaction_id='2026/20-001'),
            dict(year=2019, leading_item=20, req_code=1, transaction_id='2019/20-001')]),
        CHANGES=('national-budget-changes', CHANGE_FIELDS, [
            change(20, '00200101', 'א', 2000, 0, 0, 0, 0.5),
            change(20, '00470101', 'רזרבה', -2000),         # The other side, in the reserve
            change(24, '00240101', 'ב', -2000.5),
            change(47, '00470101', 'רזרבה', 9000),          # Without a transaction
            change(20, '00200101', 'א', 7, year=2019, pending=True, date=None)]),
        ROOF_NAMES=('concat', dict(year='integer', code='string', title='string'), [
            dict(year=2026, code='0020', title='חינוך')]),
    )
    for name, (resource, fields, rows) in inputs.items():
        monkeypatch.setattr(national_budget_changes_aggregated, name, write_package(tmp_path / name, resource, fields, rows))
    monkeypatch.setattr(national_budget_changes_aggregated, 'OUTPUT', str(tmp_path / 'full'))
    monkeypatch.setattr(national_budget_changes_aggregated, 'OUTPUT_ENRICHED', str(tmp_path / 'enriched'))
    monkeypatch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s/db.sqlite' % tmp_path)
    ai.answers.update({'200101': dict(explanation='למה ', description='הסבר'), '240101': RuntimeError('no answer')})
    run_flow(national_budget_changes_aggregated)
    return tmp_path


def item(code_title, change_id, *values, **kw):
    return dict(zip(AMOUNTS, list(values) + [0] * 5), budget_code_title=code_title, change_id=change_id, **kw)


def test_flow_writes_a_row_for_each_transaction(folder):
    package, resource, rows = read_package(folder / 'full')
    assert package['name'] == 'national-budget-changes-full'
    assert (resource['name'], resource['path']) == ('national-budget-changes', 'data/national-budget-changes.csv')
    assert resource['schema']['primaryKey'] == ['transaction_id']

    old, new = rows
    parsed = {k: json.loads(v) if v[:1] in '[{' and v else v for k, v in new.items()}
    in_any_order = {k: sorted(parsed.pop(k)) for k in ('req_title', 'budget_code_title')}
    assert in_any_order == dict(req_title=['בקשה 20', 'בקשה 24'], budget_code_title=['00200101:א', '00240101:ב'])
    assert float(parsed.pop('score')) == pytest.approx((0.0005 + 5) / 2 ** abs(datetime.date.today().year + 1 - 2026))
    assert parsed.pop('summary') in [
        {'from': [['0024', -2000.5, '0024']], 'kind': 'שינוי', 'title': title, 'to': [['0020', 2000, 'חינוך']]}
        for title in in_any_order['req_title']]
    assert parsed == dict(
        year='2026', leading_item='24', req_code='1', transaction_id='2026/20-001', change_code=[2],
        change_title=['שינוי'], change_type_id=[3], change_type_name=['סוג'], committee_id=[4], date=['2026-05-06'],
        pending=[False], is_pending='False', explanation='',    # The key is of the last request, and it has no explanation
        net_expense_diff='-0.5', gross_expense_diff='0', allocated_income_diff='0', commitment_limit_diff='0',
        personnel_max_diff='0.5', amount='-0.5',
        change_list=[item('00200101:א', '20-001', 2000, 0, 0, 0, 0.5, ai_change_explanation='למה ',
                          ai_budget_item_description='הסבר'),
                     item('00240101:ב', '24-001', -2000.5)])
    assert (old['transaction_id'], old['is_pending'], old['date'], old['score']) == ('2019/20-001', 'True', '[]', '1')
    assert json.loads(old['change_list']) == [item('00200101:א', '20-001', 7)]     # Too old for the AI


def test_flow_keeps_what_the_search_index_needs(folder):
    _, resource, _ = read_package(folder / 'full')
    es = {f['name']: {k[3:]: v for k, v in f.items() if k.startswith('es:')} for f in resource['schema']['fields']}
    keyword, number = {'es:keyword': True}, [dict(name=name, type='number') for name in AMOUNTS]
    assert es.pop('change_list') == {'itemType': 'object', 'schema': {'fields': [
        dict(name='budget_code_title', type='string', **keyword), dict(name='change_id', type='string', **keyword),
        *number, {'name': 'ai_change_explanation', 'type': 'string', 'es:hebrew': True},
        {'name': 'ai_budget_item_description', 'type': 'string', 'es:hebrew': True}]}}
    assert {name: attributes for name, attributes in es.items() if attributes} == dict(
        req_title=dict(itemType='string', title=True), change_code=dict(itemType='integer'),
        change_title=dict(itemType='string'), change_type_id=dict(itemType='integer'),
        change_type_name=dict(itemType='string', keyword=True), committee_id=dict(itemType='integer'),
        budget_code_title=dict(itemType='string', keyword=True), date=dict(itemType='date'),
        pending=dict(itemType='boolean'), explanation=dict(itemType='string', hebrew=True),
        score={'score-column': True}, summary=dict(index=False))


def test_flow_writes_a_row_for_each_change(folder):
    _, resource, rows = read_package(folder / 'enriched')
    assert 'primaryKey' not in resource['schema']
    assert [f['name'] for f in resource['schema']['fields']] == list(rows[0]) == [
        'year', 'transaction_id', 'req_title', 'change_title', 'change_type_name', 'committee_id', 'date', 'change_id',
        'pending', 'budget_code', 'budget_title', 'budget_item_description', 'change_explanation', *AMOUNTS]
    assert [(r['transaction_id'], r['change_id'], r['budget_code'], r['budget_title'], r['pending'], r['date'],
             r['net_expense_diff'], r['change_explanation'], r['budget_item_description']) for r in rows] == [
        ('2019/20-001', '20-001', '00200101', 'א', 'True', '[]', '7.0', '', ''),
        ('2026/20-001', '20-001', '00200101', 'א', 'False', '["2026-05-06"]', '2000.0', 'למה ', 'הסבר'),
        ('2026/20-001', '24-001', '00240101', 'ב', 'False', '["2026-05-06"]', '-2000.5', '', ''),
    ]


def test_flow_writes_both_tables(folder):
    url = 'sqlite:///%s/db.sqlite' % folder
    assert tables(url) == ['budget_changes', 'raw_budget_changes_enriched']
    _, _, full = read_package(folder / 'full')
    rows, key = read_table(url, 'budget_changes')
    assert key == ['transaction_id']
    assert [r['transaction_id'] for r in rows] == [r['transaction_id'] for r in full]
    assert [json.loads(r['change_list']) for r in rows] == [json.loads(r['change_list']) for r in full]

    rows, key = read_table(url, 'raw_budget_changes_enriched')
    assert key == []
    # Without the space at the end, which the file has
    assert [(r['change_id'], r['change_explanation']) for r in rows] == [
        ('20-001', None), ('20-001', 'למה'), ('24-001', None)]
