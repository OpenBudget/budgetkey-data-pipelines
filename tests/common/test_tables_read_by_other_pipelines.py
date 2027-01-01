from pathlib import Path

import yaml

import datapackage_pipelines_budgetkey

PIPELINES = Path(datapackage_pipelines_budgetkey.__file__).parent / 'pipelines'


def steps():
    for spec in sorted(PIPELINES.glob('**/pipeline-spec.yaml')):
        for name, pipeline in (yaml.safe_load(spec.read_text(encoding='utf-8')) or {}).items():
            for step in pipeline.get('pipeline') or []:
                yield ('%s/%s' % (spec.parent.relative_to(PIPELINES), name),
                       step.get('run') or step.get('flow'), step.get('parameters') or {})


def test_tables_that_other_pipelines_read_are_never_empty():
    """dump.to_sql empties a table and refills it row by row. Pipelines run in parallel, so one that reads the table
    at that time gets nothing, or only a part: on 1 January 2027 the contracts failed on an empty table of tenders."""
    read = {params['table'] for _, run, params in steps() if run == 'add_sql_resource'}
    assert 'procurement_tenders_processed' in read
    in_place = [(pipeline, table) for pipeline, run, params in steps() if run in ('dump.to_sql', 'dump_to_sql')
                for table, options in params['tables'].items()
                if table in read and options.get('mode', 'rewrite') == 'rewrite']
    assert in_place == [], 'Write these with dump_to_sql_atomic'
