import pytest
from sqlalchemy import create_engine, text

from datapackage_pipelines_budgetkey.processors import fingerprint as fingerprint_processor
from datapackage_pipelines_budgetkey.processors.fingerprint import calc_fingerprint, fingerprint


def test_simple_text_stays_the_same():
    assert calc_fingerprint("simple") == "simple"
    assert calc_fingerprint("דניה סיבוס") == "דניה סיבוס"


def test_extra_spaces():
    assert calc_fingerprint("simple ") == calc_fingerprint("simple")
    assert calc_fingerprint(" simple ") == calc_fingerprint("simple")


def test_empty_input():
    assert calc_fingerprint("") == "<empty>"
    assert calc_fingerprint(" ") == "<empty>"


def test_dashes():
    assert calc_fingerprint("רמת גן") == calc_fingerprint("רמת-גן")


def test_capital_case():
    assert calc_fingerprint("Jerusalem") == calc_fingerprint("JERUSALEM")
    assert calc_fingerprint("Jerusalem") == calc_fingerprint("jerusalem")


def test_incorporated_suffix():
    assert calc_fingerprint("דניה סיבוס") == calc_fingerprint("דניה סיבוס בעמ")
    assert calc_fingerprint('דניה סיבוס') == calc_fingerprint('דניה סיבוס בע"מ')
    assert calc_fingerprint('דניה סיבוס') == calc_fingerprint('דניה סיבוס בע"מ')
    assert calc_fingerprint('דניה סיבוס') == calc_fingerprint("דניה סיבוס בע'מ")
    assert calc_fingerprint("דניה סיבוס") == calc_fingerprint("דניה סיבוס - בעמ")


def test_regional_council():
    assert calc_fingerprint("מטה יהודה") == calc_fingerprint("מועצה אזורית מטה יהודה")
    assert calc_fingerprint("מטה יהודה") == calc_fingerprint("מ.א. מטה יהודה")
    assert calc_fingerprint("מטה יהודה") == calc_fingerprint('מוא"ז מטה יהודה')
    assert calc_fingerprint("מטה יהודה") == calc_fingerprint("מועצה איזורית מטה יהודה")


def test_city_council():
    assert calc_fingerprint("ירושלים") == calc_fingerprint("עיריית ירושלים")
    assert calc_fingerprint("ירושלים") == calc_fingerprint("עירית ירושלים")


def test_all_numbers():
    assert calc_fingerprint("334343") == "334343"
    assert calc_fingerprint('1717 בע"מ') == "1717"
    assert calc_fingerprint("קבוצת 50/19") == "19 50"


def test_numbers_are_added_to_the_name():
    assert calc_fingerprint("מפעלי 2000") == calc_fingerprint("2000 מפעלי")
    assert calc_fingerprint("מפעלי 2000") != calc_fingerprint("מפעלי 3000")
    assert calc_fingerprint("abc 123") == "123 abc"


def test_special_cases():
    assert calc_fingerprint("מועדון חבר") == calc_fingerprint("מועדון")
    assert calc_fingerprint("334343-334343") == "334343 334343"


ENTITIES = [
    ('1', '.'),
    ('2', 'THE D & H CENTER LTD.'),
    ('3', 'G & K MONTAGENGESELLSCHAFT GMBH & CO. L.P'),
    ('4', 'USER. IN-4-MATION.COM. LTD'),
    ('5', 'ר ל י ב בעמ'),
    ('6', 'מ. א. ר. בע~מ'),
    ('7', 'טל בעמ'),
    ('8', 'ל.כ. בע״מ'),
    ('9', 'מ8 ישראל בע״מ'),
]


@pytest.fixture
def link(tmp_path, monkeypatch):
    """Runs the processor on (name, company number) pairs, returns the ids of the entities it linked"""
    db = 'sqlite:///{}'.format(tmp_path / 'entities.db')
    with create_engine(db).begin() as conn:
        conn.execute(text('create table entity_fingerprints (id text, name text, kind text, fingerprint text)'))
        for id, name in ENTITIES:
            conn.execute(text("insert into entity_fingerprints values (:id, :name, 'company', :fp)"),
                         dict(id=id, name=name, fp=calc_fingerprint(name)))
    monkeypatch.setenv('DPP_DB_ENGINE', db)
    monkeypatch.setattr(fingerprint_processor, 'ids', {})
    monkeypatch.setattr(fingerprint_processor, 'fps', {})

    def func(*suppliers):
        rows = [dict(name=name, company_id=company_id) for name, company_id in suppliers]
        return [row['entity_id'] for row in fingerprint(rows, 'name', None, 'company_id', False)]
    return func


@pytest.mark.parametrize('name', [
    '.', 'JOHN WILEY & SONS INC', 'taylor&fransis group john wiley&sons ltd', 'PIX4D SA', 'מ. א. ר. בע"מ',
])
def test_names_with_almost_nothing_left_are_not_linked(link, name):
    # Without the check, each of these names has the fingerprint of an unrelated entity
    assert calc_fingerprint(name) in [calc_fingerprint(entity) for _, entity in ENTITIES]
    assert link((name, None)) == [None]


@pytest.mark.parametrize('name,entity_id', [
    ('טל', '7'), ('ל.כ. בע"מ', '8'), ('מ8 בע"מ', '9'),
])
def test_short_names_are_linked(link, name, entity_id):
    assert link((name, None)) == [entity_id]


def test_company_number_is_used_whatever_the_name_is(link):
    # Twice, since the second time comes from the cache
    assert link(('.', '1'), ('.', '1')) == ['1', '1']
    assert link(('מ. א. ר. בע"מ', '6'), ('מ. א. ר. בע"מ', '6')) == ['6', '6']


def test_company_number_is_used_when_the_name_is_of_another_entity(link):
    # The second row's number comes from the cache
    assert link(('טל', '8'), ('טל', '8')) == ['8', '8']


def test_name_is_used_when_the_number_is_unknown(link):
    assert link(('טל', '999'), ('טל', '999'), ('טל', None)) == ['7', '7', '7']


def test_unique_fingerprints_keep_all_the_entities():
    # The two funds differ only after the 30 characters that a fingerprint has
    names = ['קרן מחקרים רפואיים, פיתוח תשתית - הלל יפה', 'קרן מחקרים רפואיים, פיתוח תשתית - בני ציון', 'טל בעמ']
    rows = list(fingerprint([dict(name=name) for name in names], 'name', 'fingerprint', None, True))
    assert [row['name'] for row in rows] == names
    assert [row['fingerprint'] for row in rows] == [calc_fingerprint(names[0]), None, 'טל']
