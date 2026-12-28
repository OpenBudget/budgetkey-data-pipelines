import decimal

from datapackage_pipelines_budgetkey.pipelines.procurement.spending.accumulate_payments import accumulate_payments


def contract(*reports, order_id='4501', budget_code='01', publisher_key='משרד', first=0):
    """reports has (executed, volume) for each quarter, None when the contract isn't in the report"""
    payments = [
        dict(timestamp='%d-%d' % (2020 + i // 4, i % 4 + 1), executed=report[0], volume=report[1])
        for i, report in enumerate(reports, first) if report is not None
    ]
    last = {field: next((p[field] for p in reversed(payments) if p[field] is not None), None)
            for field in ('executed', 'volume')}
    return dict(last, order_id=order_id, budget_code=budget_code, publisher_key=publisher_key, payments=payments)


def accumulate(*contracts):
    return [(float(row['executed']), None if row['volume'] is None else float(row['volume']))
            for row in accumulate_payments(contracts)]


def history(row):
    row, = accumulate_payments([row])
    return [payment['executed'] for payment in row['payments']]


def test_payments_of_closed_lines_are_kept():
    row = contract((100, 400), (380, 400), (0, 20), (15, 20))
    assert history(row) == [100, 380, 380, 395]
    assert row['executed'] == decimal.Decimal('395')
    # What's left to pay is still 5
    assert [p['volume'] for p in row['payments']] == [400, 400, 400, 400]
    assert row['volume'] == decimal.Decimal('400')


def test_new_lines_were_added_at_the_same_time():
    assert history(contract((100, 400), (380, 400), (90, 500), (200, 500))) == [100, 380, 380, 490]
    # The next payments aren't the closed lines that came back
    assert history(contract((50, 60), (0, 70), (55, 70))) == [50, 50, 105]


def test_lines_are_closed_every_year():
    assert history(contract((100, 120), (0, 20), (110, 120), (0, 10))) == [100, 100, 110, 110]
    assert history(contract((100, 110), (30, 90), (80, 85), (20, 60))) == [100, 100, 150, 150]


def test_only_the_paid_amount_falls():
    assert accumulate(contract((100, 400), (60, 400))) == [(60, 400)]
    assert accumulate(contract((100, 400), (0, 400), (120, 400))) == [(120, 400)]


def test_only_the_value_falls():
    assert accumulate(contract((100, 400), (100, 100))) == [(100, 100)]


def test_closed_lines_that_come_back_are_not_counted_twice():
    assert history(contract((300, 400), (50, 100), (300, 400), (320, 400))) == [300, 300, 300, 320]


def test_a_wrong_amount_in_one_report():
    assert history(contract((100, 400), (9000, 9000), (100, 400))) == [100, 9000, 100]


def test_part_of_the_value_was_cancelled():
    # 100 were paid out of a line of 250
    assert accumulate(contract((180, 500), (80, 250))) == [(180, 350)]


def test_amount_that_moved_to_another_budget_code():
    assert accumulate(contract((100, 100), (0, 0)), contract((0, 0), (100, 100), budget_code='02')) == \
        [(0, 0), (100, 100)]
    assert accumulate(contract((100, 100), (0, 0)), contract(None, (100, 100), budget_code='02')) == \
        [(0, 0), (100, 100)]
    # 60 moved, and 40 were closed
    assert accumulate(contract((100, 100), (0, 0)), contract((0, 0), (60, 60), budget_code='02')) == \
        [(40, 40), (60, 60)]


def test_the_same_number_in_two_offices():
    assert accumulate(contract((100, 100), (0, 0)), contract((0, 0), (100, 100), publisher_key='אחר')) == \
        [(100, 100), (100, 100)]


def test_different_orders():
    assert accumulate(contract((100, 100), (0, 0)), contract((0, 0), (100, 100), order_id='4502')) == \
        [(100, 100), (100, 100)]


def test_copies_of_a_report():
    row = contract((100, 400), (380, 400), (390, 400))
    row['payments'].insert(2, dict(timestamp='2020-2', executed=0, volume=30))
    assert history(row) == [100, 380, 390]


def test_missing_amounts_are_the_last_known_ones():
    assert history(contract((10, 50), (None, 50), (20, 50), (None, 50))) == [10, 10, 20, 20]
    assert history(contract((None, 50), (None, 50))) == [0, 0]
    assert history(contract((None, 50), (5, 50))) == [0, 5]
    assert accumulate(contract((50, 80), (None, 10), (60, None))) == [(60, 10)]
    assert accumulate(contract((None, None))) == [(0, None)]


def test_negative_amounts():
    assert history(contract((-500, -400), (-700, -600))) == [-500, -500]
    assert accumulate(contract((-500, -400))) == [(-500, -400)]
