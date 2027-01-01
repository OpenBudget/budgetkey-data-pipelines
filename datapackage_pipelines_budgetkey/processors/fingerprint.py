import re
import os

from sqlalchemy import create_engine, text

from datapackage_pipelines_budgetkey.common.dpp_step import run_as_dpp_step

DIGITS = re.compile(r'\d\d+')
ENGLISH = re.compile('[a-zA-Z]+')

CLEAN_WORDS = [ 'בע"מ',
                'בע״מ',
                'בעמ',
                "בע'מ",
                '(חל"צ)',
                '(חל״צ)',
                'חברה לתועלת הציבור',
                'בע"מ.',
                'אינק.',
                'לימיטד',
                'בע"מ"',
                'בע,מ',
                'עב"מ',
                'בע"ם',
                '(ע"ר)',
                ')ע"ר(',
                "(ע''ר)",
                'בע"מ (חל"צ)',
                '(ער)',
                '{ער}',
                '}ער{',
                '(חלצ)',
                'ישראל',
                '.'
                ]

CLEAN_TITLES = [ 'עירית',
                 'עיריית',
                 'מ.א.',
                 "מ.מ.",
                 'מ.א',
                 "מ.מ",
                 "מ. מ.",
                 "מ. א.",
                 "מועצה איזורית",
                 "מועצה אזורית",
                 "מועצה מקומית",
                 'מוא"ז',
                 'עמותת',
                 'קבוצת'
                 ]

SIMPLIFICATIONS = [
                    ('*', ''),
                    ('%', ''),
                    (" אל-", " "),
                    ('"', ''),
                    ('״', ''),
                    ('~', ''),
                    ("'", ""),
                    ("-", " "),
                    ("וו", "ו"),
                    ("יי", "י"),
                    (",", ""),
                    (". ", " "),
                    (".", " "),
                    (")", " "),
                    ("(", " "),
                    ("/", " "),
                    ("\\", " "),
                    ("\u00AD", " "),
                    ("המועצה הדתית", "מ.ד."),
                    ("מועצה דתית", "מ.ד."),
                 ]


def calc_fingerprint(name):
    tgt = name
    options = []
    if tgt is not None:
        tgt = name.strip().lower()
        options.append(tgt)

        done = False
        while not done:
            done = True
            for suffix in CLEAN_WORDS:
                for l in range(len(suffix), 0, -1):
                    if tgt.endswith(' ' + suffix[:l]):
                        tgt = tgt[:-l].strip()
                        options.append(tgt)
                        done = False
                        break

        for prefix in CLEAN_TITLES:
            if tgt.startswith(prefix + ' '):
                tgt = tgt[len(prefix)+1:]
                options.append(tgt)

        for f, t in SIMPLIFICATIONS:
            tgt = tgt.replace(f, t)

        options.append(tgt)

        digits = DIGITS.findall(tgt)

        tgt = DIGITS.sub('', tgt)
        options.append(tgt)

        tgt = ENGLISH.sub('', tgt)
        options.append(tgt)

        tgt = tgt.strip()
        if not tgt:
            tgt = options[0]
            for opt in reversed(options):
                if opt and opt.strip():
                    tgt = opt.strip()
                    break
            if DIGITS.search(tgt):
                # The name has only digits, and they are already in it
                digits = []
        
        if len(tgt) < 20 and len(digits) > 0:
            tgt = tgt + ' ' + ' '.join(sorted(digits))

        tgt = ' '.join(sorted(tgt[:30].split()))

    if not tgt:
        tgt = '<empty>'
        
    return tgt


def can_match_by_name(fp):
    """
    Whether a fingerprint says enough about the name to look up an entity by it.
    calc_fingerprint removes English words and company suffixes, so all that's left of names like
    "JOHN WILEY & SONS INC" or "PIX4D SA" is "&" or "4", which many unrelated names share.
    """
    return sum(c.isalnum() for c in fp) >= 2


def with_fingerprints(rows, name_field, target_field, unique):
    used = set()
    for row in rows:
        fp = calc_fingerprint(row[name_field])
        if unique:
            if fp in used:
                # Still in the table, so it can be found by its id
                fp = None
            else:
                used.add(fp)
        row[target_field] = fp
        yield row


FIND_ENTITY = {
    column: text('select id, name, kind from entity_fingerprints where %s=:value limit 1' % column)
    for column in ('id', 'fingerprint')
}


def find_entity(conn, column, value, found):
    """(id, name, kind), or None. found has the entities that were already found by this column"""
    if value not in found:
        entity = conn.execute(FIND_ENTITY[column], dict(value=value)).first()
        if entity is None:
            return None
        found[value] = tuple(entity)
    return found[value]


def with_entities(rows, name_field, id_field):
    by_id, by_fingerprint = {}, {}
    with create_engine(os.environ['DPP_DB_ENGINE']).connect() as conn:
        for row in rows:
            entity = None
            if id_field and row[id_field]:
                entity = find_entity(conn, 'id', row[id_field], by_id)
            if entity is None:
                fp = calc_fingerprint(row[name_field])
                if can_match_by_name(fp):
                    entity = find_entity(conn, 'fingerprint', fp, by_fingerprint)
            row['entity_id'], row['entity_name'], row['entity_kind'] = entity or (None, None, None)
            yield row


def fingerprint(rows, src_field, tgt_field, src_id_field, unique_fingerprints):
    if tgt_field:
        return with_fingerprints(rows, src_field, tgt_field, unique_fingerprints)
    return with_entities(rows, src_field, src_id_field)


def add_fingerprint(resource, source_field, target_field=None, source_id_field=None, unique_fingerprints=False):
    """
    With a target_field: adds the fingerprint of the name in source_field. With unique_fingerprints, only the first
    row with each fingerprint gets it.
    Without a target_field: finds the entity in the table entity_fingerprints, by the id in source_id_field and then by
    the name, and adds its entity_id, entity_name and entity_kind.
    """
    def func(package):
        descriptor = next(res for res in package.pkg.descriptor['resources'] if res['name'] == resource)
        if target_field:
            descriptor['schema']['fields'].append({
                'name': target_field,
                'type': 'string',
                'es:index': False
            })
        else:
            descriptor['schema']['fields'].extend([{
                'name': 'entity_id',
                'type': 'string',
                'es:keyword': True
            }, {
                'name': 'entity_name',
                'type': 'string'
            }, {
                'name': 'entity_kind',
                'type': 'string',
                'es:keyword': True
            }])
        yield package.pkg
        for res in package:
            if res.res.name == resource:
                yield fingerprint(res, source_field, target_field, source_id_field, unique_fingerprints)
            else:
                yield res

    return func


if __name__ == "__main__":
    run_as_dpp_step(lambda parameters: add_fingerprint(
        parameters['resource-name'],
        parameters['source-field'],
        target_field=parameters.get('target-field'),
        source_id_field=parameters.get('source-id-field'),
        unique_fingerprints=parameters.get('unique-fingerprints', False),
    ))
