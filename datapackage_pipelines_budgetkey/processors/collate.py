import copy
from datetime import date
from decimal import Decimal

from dataflows.helpers.resource_matcher import ResourceMatcher

from datapackage_pipelines_budgetkey.common.dpp_step import run_as_dpp_step


def val(v):
    if isinstance(v, Decimal):
        v = float(v)
    elif isinstance(v, date):
        v = v.isoformat()
    return v


def collate(key, collated_field_name, resource=None):
    """
    Moves all the fields that aren't in the key into one field, of type object.
    Their schema is kept in its es:schema, and in the package, as collated-schema:<resource>:<field>.
    """
    assert isinstance(key, list)

    def update_descriptor(dp, res):
        outer_fields = [field for field in res['schema']['fields'] if field['name'] in key]
        inner_fields = [field for field in res['schema']['fields'] if field['name'] not in key]
        outer_fields.append({
            'name': collated_field_name,
            'type': 'object',
            'es:schema': {
                'fields': inner_fields
            }
        })
        schema = {
            'fields': outer_fields,
        }
        pk = res['schema'].get('primaryKey')
        if pk is not None:
            schema['primaryKey'] = pk
        res['schema'] = schema
        dp['collated-schema:{}:{}'.format(res['name'], collated_field_name)] = {
            'fields': copy.deepcopy(inner_fields)
        }

    def process_rows(rows):
        for row in rows:
            inner = dict(
                (k, val(v))
                for k, v in row.items()
                if k not in key
            )
            outer = dict(
                (k, v)
                for k, v in row.items()
                if k in key
            )
            outer[collated_field_name] = inner
            yield outer

    def func(package):
        dp = package.pkg.descriptor
        matcher = ResourceMatcher(resource, dp)
        for res in dp['resources']:
            if matcher.match(res['name']):
                update_descriptor(dp, res)
        yield package.pkg
        for res in package:
            yield process_rows(res) if matcher.match(res.res.name) else res

    return func


if __name__ == '__main__':
    run_as_dpp_step(lambda parameters: collate(
        parameters['key'],
        parameters['collated-field-name'],
        resource=parameters.get('resource'),
    ))
