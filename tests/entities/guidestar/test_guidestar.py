import os
from datapackage_pipelines.utilities.lib_test_helpers import ProcessorFixtureTestsBase


HERE = os.path.dirname(os.path.abspath(__file__))
ROOT_PATH = os.path.join(HERE, '..', '..', '..')


class GuidestarFixtureTests(ProcessorFixtureTestsBase):
    # The API's data changes all the time (turnover, number of employees...), so the tests use
    # saved responses (in api_responses/) and don't need credentials or network access.
    # These were not recorded: they're rebuilt from the results that the tests expected when they
    # still used the API itself.

    def _get_processor_file(self, processor):
        assert processor.strip() == 'entities.associations.guidestar.scraper'
        return os.path.join(HERE, 'run_scraper_offline.py')

    def _get_procesor_env(self, filename):
        return dict(
            PYTHONPATH=ROOT_PATH,
            GUIDESTAR_USERNAME='test-user',
            GUIDESTAR_PASSWORD='test-password',
        )

for filename, _func in GuidestarFixtureTests(os.path.join(HERE, 'fixtures')).get_tests():
    globals()['test_guidestar_%s' % filename] = _func
