"""Writes resources to DB tables, replacing each table at once when all the rows are written (see
common/dump_to_sql_atomic.py). Takes the same `tables` parameter as dump.to_sql.

    - flow: datapackage_pipelines_budgetkey.processors.dump_to_sql_atomic
      parameters:
        tables:
          my_table:
            resource-name: my-resource
"""
import os

import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic


def flow(parameters, *_):
    return DF.Flow(
        dump_to_sql_atomic(parameters['tables'], engine=os.environ['DPP_DB_ENGINE']),
    )
