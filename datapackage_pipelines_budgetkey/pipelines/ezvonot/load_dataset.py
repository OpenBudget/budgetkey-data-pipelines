"""Legacies left to the state: one file of data.gov.il, to a folder and a table"""
import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic
from datapackage_pipelines_budgetkey.processors import data_gov_il_resource

INTEGER = dict(type='integer')
NUMBER = dict(type='number')
STRING = dict(type='string')
DATE = dict(type='date', format='%d/%m/%Y')

# For each dataset, the name of its file, and the source and type of each field
DATASETS = {
    'deposits': dict(
        file='קובץ הפקדות',
        fields=dict(
            internal_id=('_id', INTEGER),
            deposit_type=('ארץ', STRING),
            state=('מדינה', STRING),
            deposit_in_original_currency=('מטבע מקור של ההפקדה', NUMBER),
            deposit_id=('מספר הפקדה', INTEGER),
            original_currency=('סוג מטבע מקור', STRING),
            deposit_in_nis=('סכום לאחר המרה לשקלים', NUMBER),
            deposit_date=('תאריך הפקדה', DATE),
            received_date=('תאריך קבלה', DATE),
        ),
    ),
    'accounts': dict(
        file='קובץ חשבונות המרכיבים את החלטות הועדה',
        fields=dict(
            internal_id=('_id', INTEGER),
            internal_account_id=('מספר חשבון פנימי', INTEGER),
            internal_protocol_id=('מספר פנימי של הפרוטוקול', INTEGER),
            case_id=('מספר תיק', INTEGER),
            paid_sum=('סה~כ שולם', INTEGER),
            canceled_sum=('סכום שבוטל ע~י הוועדה', INTEGER),
            designated_sum=('סכום שהוקצה ע~י וועדת העזבונות', INTEGER),
        ),
    ),
    'cases': dict(
        file='קובץ תיקים',
        fields=dict(
            internal_id=('_id', INTEGER),
            country=('ארץ התיק', STRING),
            has_specific_purpose=('האם קיים הקדש', STRING),  # 'לא קיים  הקדש', 'אחרת קיים הקדש'
            case_id=('מספר תיק', INTEGER),
            main_status=('סטטוס ראשי של התיק', STRING),  # 'טרום תיק', 'בתהליך סגירה', 'סגור', 'פתוח', ''
            closing_reason=('סיבת סגירה של התיק', STRING),  # 'תרומה', 'צוואה', 'קרן', ''
            closing_date=('תאריך סגירה של התיק', DATE),
            opening_date=('תאריך פתיחת התיק', DATE),
        ),
    ),
    'purposes': dict(
        file='קובץ ייעודים',
        fields=dict(
            internal_id=('_id', INTEGER),
            # '', 'ישירות מהמחלקה', 'נדרשת הנצחה', 'וועדה ציבורית', 'למרכז (וועדה)'
            payment_method=('אופן ביצוע התשלום', STRING),
            primary_subject=('הנושא העיקרי של הייעוד', STRING),
            case_id=('מספר תיק', INTEGER),
            # 'נדרשת הנצחה', ' אלמנות ויתומי צה"ל"', 'לא נדרשת הנצחה'
            memorialization_required=('נדרשת הנצחה', STRING),
            subject=('נושא', STRING),
            sub_subject=('תת נושא של הייעוד', STRING),
        ),
    ),
    'decisions': dict(
        file='קובץ החלטות וועדה',
        fields=dict(
            internal_id=('_id', INTEGER),
            request_reason=('מטרת הבקשה', STRING),
            request_id=('מספר החלטה', INTEGER),
            protocol_id=('מספר פרוטוקול', INTEGER),
            internal_protocol_id=('מספר פרוטוקול פנימי', INTEGER),
            case_id=('מספר תיק', INTEGER),
            decided_sum=('סה~כ סכום עליו החליטה הוועדה', INTEGER),
            canceled_sum=('סה~כ סכום שבוטל ע~י הוועדה', INTEGER),
            paid_sum=('סה~כ סכום ששולם', INTEGER),
            calculated_paid_sum=('סה~כ שולם מחושב', INTEGER),
            receiving_institute_name=('שם המוסד אליו יועבר התשלום', STRING),
            receiving_ministry_name=('שם המשרד אליו יועבר התשלום', STRING),
            decision_date=('תאריך ההחלטה של הועד', DATE),
        ),
    ),
}


def pick_fields(dataset):
    fields = DATASETS[dataset]['fields']
    return DF.Flow(
        DF.concatenate({name: [column] for name, (column, _) in fields.items()},
                       target=dict(name='ezvonot_' + dataset)),
        *[DF.set_type(name, **options) for name, (_, options) in fields.items()],
    )


def flow(parameters, *_):
    dataset = parameters['dataset']
    name = 'ezvonot_' + dataset
    return DF.Flow(
        data_gov_il_resource.flow({'dataset-name': 'ezvonot2018', 'resource-name': DATASETS[dataset]['file']}),
        pick_fields(dataset),
        DF.update_package(name=name, title='Post mortem donations'),
        DF.dump_to_path(parameters['out-path']),
        dump_to_sql_atomic({name: {'resource-name': name}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
