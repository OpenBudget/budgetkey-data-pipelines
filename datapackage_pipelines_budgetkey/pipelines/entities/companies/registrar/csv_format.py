from dataflows.processors.dumpers.formats import CSVFormat


class PlainBooleans(CSVFormat):
    """DF.dump_to_path adds trueValues and falseValues to boolean fields. entities/all copies the attributes of the
    companies' fields to its details, and from there they get to the search index, so leave them as they are."""
    PYTHON_DIALECT = {kind: values for kind, values in CSVFormat.PYTHON_DIALECT.items() if kind != 'boolean'}
