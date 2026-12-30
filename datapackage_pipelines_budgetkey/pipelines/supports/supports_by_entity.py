"""Total supports of each entity"""
import dataflows as DF

INPUT = '/var/datapackages/supports/with-entities/datapackage.json'
OUTPUT = '/var/datapackages/supports/supports-by-entity'

FIELDS = {
    'id': dict(name='entity_id'),
    'name': dict(name='entity_name'),
    'kind': dict(name='entity_kind'),
    'amount_alltime': dict(name='amount_total', aggregate='sum'),
    'amount': dict(name='amount_supports', aggregate='sum'),
    'amount_supports_alltime': dict(name='amount_total', aggregate='sum'),
    'amount_supports': dict(name='amount_supports', aggregate='sum'),
    'min_year': dict(name='year_requested', aggregate='min'),
    'max_year': dict(name='year_paid', aggregate='max'),
}


def totals():
    return DF.Flow(
        DF.join_with_self('supports', ['entity_id'], FIELDS),
        DF.update_resource('supports', name='supports-by-entity'),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='supports'),
        totals(),
        DF.update_package(name='supports-by-entity', title='Total supports, by entity id'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
