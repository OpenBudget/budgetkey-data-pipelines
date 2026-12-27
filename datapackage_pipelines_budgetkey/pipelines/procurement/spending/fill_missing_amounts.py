from datapackage_pipelines.wrapper import process


def process_row(row, row_index, spec, resource_index, parameters, stats):
    """Some reports don't say how much was paid for an order. The amount is cumulative, so it's at least what the
    previous report said, or zero when there's none."""
    if spec['name'] != parameters['resource']:
        return row
    executed = 0
    for payment in row['payments']:
        if payment['executed'] is None:
            payment['executed'] = float(executed)
        executed = payment['executed']
    if row['executed'] is None:
        row['executed'] = 0
    return row


if __name__ == '__main__':
    process(process_row=process_row)
