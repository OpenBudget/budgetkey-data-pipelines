"""This year's budget, summed by the two levels of its functional classification"""
import datetime

import dataflows as DF

INPUT = '/var/datapackages/budget/national/processed/aggregated-yearly/datapackage.json'
OUTPUT = '/var/datapackages/budgetkey/budget-functional-aggregates'
NAME = 'budget-functional-aggregates'


def budget_items(year):
    """The most detailed items of the year (those with a code of 10 characters)"""
    def func(package):
        resource = package.pkg.descriptor['resources'][0]
        resource['name'] = NAME
        resource['schema']['fields'] = [
            {'name': 'func_cls_title_1', 'type': 'string'},
            {'name': 'func_cls_title_2', 'type': 'string'},
            {'name': 'net_revised', 'type': 'integer'},
            {'name': 'year', 'type': 'integer'},
        ]
        yield package.pkg
        for rows in package:
            yield (
                dict(
                    func_cls_title_1=row['func_cls_title_1'][0],
                    func_cls_title_2=row['func_cls_title_2'][0],
                    net_revised=int(row['net_revised'] or 0),
                    year=row['year'],
                )
                for row in rows
                if len(row['code']) == 10 and row['year'] == year
            )
    return func


def aggregates(year):
    return DF.Flow(
        budget_items(year),
        DF.join_with_self(NAME, ['func_cls_title_1', 'func_cls_title_2'], dict(
            func_cls_title_1=None,
            func_cls_title_2=None,
            net_revised=dict(aggregate='sum'),
        )),
    )


def flow(*_):
    return DF.Flow(
        DF.load(INPUT, resources='budget'),
        aggregates(datetime.datetime.now().year),
        DF.printer(),
        DF.update_package(name=NAME, title='Main Page - Aggregated budget by functional classifications'),
        DF.dump_to_path(OUTPUT),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
