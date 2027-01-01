import datetime

from datapackage_pipelines_budgetkey.common.dpp_step import run_as_dpp_step


def get_min_year(now):
    return (now - datetime.timedelta(weeks=26)).year - 3


def limit_last_years(year_column, target_column, amount_column=None, as_bool=False, now=None):
    """
    Adds a field with the amount if the year is one of the last years, and 0 if it isn't (or if there's no year).
    With as_bool, the field says whether it's one of the last years.
    The field is added to the schema of the first resource only, but to the rows of all of them.
    """
    min_year = get_min_year(now or datetime.datetime.now())

    def process_rows(rows):
        for row in rows:
            year = row[year_column]
            is_last = year is not None and year >= min_year
            if as_bool:
                row[target_column] = is_last
            else:
                row[target_column] = row[amount_column] if is_last else 0
            yield row

    def func(package):
        package.pkg.descriptor['resources'][0]['schema']['fields'].append({
            'name': target_column,
            'type': 'boolean' if as_bool else 'number'
        })
        yield package.pkg
        for res in package:
            yield process_rows(res)

    return func


if __name__ == '__main__':
    run_as_dpp_step(lambda parameters: limit_last_years(
        parameters['year_column'],
        parameters['target_column'],
        amount_column=parameters.get('amount_column'),
        as_bool=parameters.get('as_bool'),
    ))
