import csv
import datetime
import json
import sqlite3
from decimal import Decimal

import dataflows as DF
import pytest
from dataflows.base.exceptions import ProcessorError

from datapackage_pipelines_budgetkey.pipelines.ezvonot.load_dataset import DATASETS, flow, pick_fields
from datapackage_pipelines_budgetkey.processors import data_gov_il_resource

# One made-up row of each file, in the order of its columns. The files end with a column that has no name.
SOURCE = {
    'deposits': {
        'מספר הפקדה': '11', 'תאריך קבלה': '03/02/2020', 'מטבע מקור של ההפקדה': '100.50',
        'סכום לאחר המרה לשקלים': '350.25', 'תאריך הפקדה': '05/04/2021', 'סוג מטבע מקור': 'דולר',
        'מדינה': 'ישראל', 'ארץ': 'הארץ', '': '',
    },
    'accounts': {
        'מספר פנימי של הפרוטוקול': '1', 'מספר תיק': '2', 'מספר חשבון פנימי': '3',
        'סכום שהוקצה ע~י וועדת העזבונות': '4', 'סה~כ שולם': '5', 'סכום שבוטל ע~י הוועדה': '-6', '': '',
    },
    'cases': {
        'מספר תיק': '2', 'תאריך פתיחת התיק': '03/02/2020', 'סטטוס ראשי של התיק': 'סגור', 'ארץ התיק': 'ישראל',
        'תאריך סגירה של התיק': '05/04/2021', 'סיבת סגירה של התיק': 'צוואה', 'האם קיים הקדש': 'לא קיים  הקדש', '': '',
    },
    'purposes': {
        'מספר תיק': '2', 'נושא': 'חינוך', 'הנושא העיקרי של הייעוד': 'ילדים', 'תת נושא של הייעוד': 'מלגות',
        'נדרשת הנצחה': 'לא נדרשת הנצחה', 'אופן ביצוע התשלום': 'וועדה ציבורית', '': '',
    },
    'decisions': {
        'מספר פרוטוקול פנימי': '1', 'מספר תיק': '2', 'סה~כ שולם מחושב': '3', 'סה~כ סכום שבוטל ע~י הוועדה': '4',
        'סה~כ סכום עליו החליטה הוועדה': '5', 'סה~כ סכום ששולם': '6', 'שם המשרד אליו יועבר התשלום': 'משרד',
        'שם המוסד אליו יועבר התשלום': 'מוסד ', 'תאריך ההחלטה של הועד': '03/02/2020', 'מספר פרוטוקול': '7',
        'מספר החלטה': '8', 'מטרת הבקשה': 'מטרה', '': '',
    },
}

# internal_id is always empty: the files no longer have the column _id
EXPECTED = {
    'deposits': dict(
        deposit_id=11, received_date=datetime.date(2020, 2, 3), deposit_in_original_currency=Decimal('100.50'),
        deposit_in_nis=Decimal('350.25'), deposit_date=datetime.date(2021, 4, 5), original_currency='דולר',
        state='ישראל', deposit_type='הארץ', internal_id=None),
    'accounts': dict(
        internal_protocol_id=1, case_id=2, internal_account_id=3, designated_sum=4, paid_sum=5, canceled_sum=-6,
        internal_id=None),
    'cases': dict(
        case_id=2, opening_date=datetime.date(2020, 2, 3), main_status='סגור', country='ישראל',
        closing_date=datetime.date(2021, 4, 5), closing_reason='צוואה', has_specific_purpose='לא קיים  הקדש',
        internal_id=None),
    'purposes': dict(
        case_id=2, subject='חינוך', primary_subject='ילדים', sub_subject='מלגות',
        memorialization_required='לא נדרשת הנצחה', payment_method='וועדה ציבורית', internal_id=None),
    'decisions': dict(
        internal_protocol_id=1, case_id=2, calculated_paid_sum=3, canceled_sum=4, decided_sum=5, paid_sum=6,
        receiving_ministry_name='משרד', receiving_institute_name='מוסד ', decision_date=datetime.date(2020, 2, 3),
        protocol_id=7, request_id=8, request_reason='מטרה', internal_id=None),
}


def run(dataset, rows):
    rows, package, _ = DF.Flow(rows, pick_fields(dataset)).results()
    assert [r.name for r in package.resources] == ['ezvonot_' + dataset]
    return rows[0], package.resources[0].schema.descriptor['fields']


@pytest.mark.parametrize('dataset', DATASETS)
def test_fields_of_each_dataset(dataset):
    rows, fields = run(dataset, [SOURCE[dataset]])
    assert rows == [EXPECTED[dataset]]
    assert [f['name'] for f in fields] == list(EXPECTED[dataset])      # In the order of the file


def test_missing_values():
    empty = dict.fromkeys(SOURCE['deposits'], '')
    rows, _ = run('deposits', [dict(empty, **{'מספר הפקדה': '11'}), SOURCE['deposits']])
    assert rows[0] == dict(
        deposit_id=11, received_date=None, deposit_in_original_currency=None, deposit_in_nis=None, deposit_date=None,
        original_currency=None, state=None, deposit_type=None, internal_id=None)
    assert rows[1] == EXPECTED['deposits']


def test_a_column_that_is_not_in_the_file_is_empty_and_last():
    source = {k: v for k, v in SOURCE['cases'].items() if k != 'תאריך פתיחת התיק'}
    rows, fields = run('cases', [source])
    assert rows == [dict(EXPECTED['cases'], opening_date=None)]
    assert [(f['name'], f['type']) for f in fields[-2:]] == [('internal_id', 'integer'), ('opening_date', 'date')]


@pytest.mark.parametrize('dataset,column,value', [
    ('accounts', 'סה~כ שולם', '12.5'),
    ('accounts', 'סה~כ שולם', '1,200'),
    ('deposits', 'סכום לאחר המרה לשקלים', 'אין'),
    ('deposits', 'תאריך קבלה', '2020-02-03'),
    ('deposits', 'תאריך קבלה', '31/02/2020'),
])
def test_a_value_that_does_not_match_its_type_stops_the_run(dataset, column, value):
    with pytest.raises(ProcessorError) as e:
        run(dataset, [SOURCE[dataset], dict(SOURCE[dataset], **{column: value})])
    assert 'can\'t cast value "%s"' % value in str(e.value.cause.cast_error)


@pytest.fixture
def run_flow(tmp_path, monkeypatch):
    """Runs the whole flow, with a local file instead of data.gov.il and a local DB"""
    monkeypatch.setenv('DATAFLOWS_DB_ENGINE', 'sqlite:///%s' % (tmp_path / 'db.sqlite'))

    def func(dataset, rows):
        path = tmp_path / 'source.csv'
        with open(path, 'w', newline='', encoding='utf-8') as f:
            csv.writer(f).writerows([list(SOURCE[dataset])] + [list(row.values()) for row in rows])

        def get_resource(_, dataset_name, resource_name):
            assert (dataset_name, resource_name) == ('ezvonot2018', DATASETS[dataset]['file'])
            return 'https://data.gov.il/source.csv', str(path)

        monkeypatch.setattr(data_gov_il_resource, 'get_resource', get_resource)
        flow({'dataset': dataset, 'out-path': str(tmp_path / dataset)}).process()
    return func


def read(tmp_path):
    with open(tmp_path / 'accounts/data/ezvonot_accounts.csv', newline='') as f:
        rows = list(csv.DictReader(f))
    with sqlite3.connect(tmp_path / 'db.sqlite') as db:
        tables = [t for t, in db.execute("select name from sqlite_master where type = 'table'")]
        return rows, tables, db.execute('select case_id, paid_sum from ezvonot_accounts').fetchall()


def test_writes_a_folder_and_a_table(tmp_path, run_flow):
    run_flow('accounts', [SOURCE['accounts'], dict(SOURCE['accounts'], **{'מספר תיק': '9'})])
    rows, tables, table = read(tmp_path)
    assert [(r['case_id'], r['paid_sum'], r['internal_id']) for r in rows] == [('2', '5', ''), ('9', '5', '')]
    assert (tables, table) == (['ezvonot_accounts'], [(2, 5), (9, 5)])

    with open(tmp_path / 'accounts/datapackage.json') as f:
        package = json.load(f)
    assert (package['name'], package['title']) == ('ezvonot_accounts', 'Post mortem donations')
    assert package['sources'] == [{'title': 'ezvonot2018/קובץ חשבונות המרכיבים את החלטות הועדה',
                                   'path': 'https://data.gov.il/source.csv'}]


def test_a_run_that_fails_leaves_the_folder_and_the_table_as_they_were(tmp_path, run_flow):
    run_flow('accounts', [SOURCE['accounts']])
    before = read(tmp_path)
    with pytest.raises(ProcessorError):
        run_flow('accounts', [SOURCE['accounts']] * 2 + [dict(SOURCE['accounts'], **{'מספר תיק': 'אין'})])
    rows, _, table = read(tmp_path)
    assert (rows, table) == (before[0], before[2])
