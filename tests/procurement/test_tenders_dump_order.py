from decimal import Decimal
from pathlib import Path

import dataflows as DF
import yaml
from sqlalchemy import create_engine

import datapackage_pipelines_budgetkey
from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

PIPELINES = Path(datapackage_pipelines_budgetkey.__file__).parent / 'pipelines'


def test_amounts_inside_lists_can_be_written_to_the_table_and_then_to_the_file(tmp_path):
    """The rows of tenders have Decimals inside `awardees`. Writing to the table turns them into floats, and
    dump_to_path fails on them, so with the steps in the other order the tenders failed on 1 January 2027."""
    spec = yaml.safe_load((PIPELINES / 'procurement/tenders/pipeline-spec.yaml').read_text(encoding='utf-8'))
    engine = create_engine('sqlite:///%s' % (tmp_path / 'db.sqlite'))
    dumps = []
    for step in spec['processed']['pipeline']:
        step_name = (step.get('run') or step['flow']).split('.')[-1]
        if step_name == 'dump_to_path':
            dumps.append(DF.dump_to_path(str(tmp_path / 'out')))
        elif step_name == 'dump_to_sql_atomic':
            dumps.append(dump_to_sql_atomic({'t': {'resource-name': 'rows'}}, engine=engine))
    assert len(dumps) == 2

    rows = [{'id': 1, 'awardees': [{'executed': Decimal('5308.29'), 'payments': [['2022-3', Decimal('0.1')]]}]}]
    DF.Flow(rows, DF.update_resource(-1, name='rows', path='rows.csv'), *dumps).process()

    assert '5308.29' in (tmp_path / 'out' / 'rows.csv').read_text(encoding='utf-8')
    with engine.connect() as conn:
        assert conn.exec_driver_sql('select count(*) from t').scalar() == 1
