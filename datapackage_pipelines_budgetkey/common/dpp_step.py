"""Runs a dataflows step as a dpp processor ("run: ..." in pipeline-spec.yaml), so that one function serves both.

dpp's own spew_flow isn't used, since it changes the data on the way: it strips the spaces around every text, in all
the resources, and writes the default values of missing attributes into the descriptor. Here the step gets what dpp
sent, as it is.
"""
from types import SimpleNamespace

from datapackage_pipelines.wrapper import ingest, spew


class DppPackage:
    """What a step needs of dataflows' PackageWrapper: package.pkg.descriptor, and resources with res.name"""

    def __init__(self, descriptor, resources):
        self.pkg = SimpleNamespace(descriptor=descriptor)
        self.resources = resources

    def __iter__(self):
        for rows in self.resources:
            rows.res = SimpleNamespace(name=rows.spec['name'])
            yield rows


def run_as_dpp_step(get_step):
    """get_step gets the parameters in the YAML, and returns the step: a function(package)"""
    parameters, descriptor, resources = ingest()
    step = get_step(parameters)(DppPackage(descriptor, resources))
    spew(next(step).descriptor, step)
