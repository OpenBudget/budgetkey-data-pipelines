from dataflows.helpers.resource_matcher import ResourceMatcher

from datapackage_pipelines_budgetkey.common.dpp_step import run_as_dpp_step


def unwind_array(array_field, unwound_field, resource=None):
    """Replaces each row with a row for each item of its array. Rows with an empty array, or without one, are dropped"""

    def update_schema(schema):
        field = [f for f in schema['fields'] if f['name'] == array_field][0]
        schema['fields'] = [f for f in schema['fields'] if f['name'] != array_field]
        schema['fields'].append({
            'name': unwound_field,
            'type': field.get('es:itemType', 'string')
        })

    def process_rows(rows):
        for row in rows:
            array = row.get(array_field)
            if array:
                rest = {k: v for k, v in row.items() if k != array_field}
                for item in array:
                    # A new row each time, as the next steps of a flow may keep or change the one they got
                    yield {**rest, unwound_field: item}

    def func(package):
        dp = package.pkg.descriptor
        matcher = ResourceMatcher(resource, dp)
        for res in dp['resources']:
            if matcher.match(res['name']):
                update_schema(res['schema'])
        yield package.pkg
        for res in package:
            yield process_rows(res) if matcher.match(res.res.name) else res

    return func


if __name__ == '__main__':
    run_as_dpp_step(lambda parameters: unwind_array(
        parameters['array-field'],
        parameters['unwound-field'],
        resource=parameters.get('resource'),
    ))
