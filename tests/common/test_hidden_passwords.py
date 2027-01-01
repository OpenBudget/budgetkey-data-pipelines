import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
PASSWORD = 'pa55-of-the-db'
DB = 'postgresql://someone:%s@127.0.0.1:1/db' % PASSWORD


def stderr_of(code, *args, **env):
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(ROOT), os.environ.get('PYTHONPATH', '')]),
               DPP_DB_ENGINE=DB, **env)
    return subprocess.run([sys.executable, *args, '-c', code], env=env, stderr=subprocess.PIPE,
                          stdout=subprocess.PIPE, encoding='utf8').stderr


@pytest.mark.parametrize('code', [
    'import os; raise ValueError(os.environ["DPP_DB_ENGINE"])',
    'import os, sys; print(os.environ["DPP_DB_ENGINE"], file=sys.stderr)',
    'import os, logging; logging.basicConfig(); logging.error("engine %r", os.environ["DPP_DB_ENGINE"])',
    'import os, logging; logging.basicConfig()\n'
    'try: raise ValueError(os.environ["DPP_DB_ENGINE"])\nexcept ValueError: logging.exception("failed")',
    'import os, traceback\ntry: raise ValueError(os.environ["DPP_DB_ENGINE"])\nexcept ValueError: traceback.print_exc()',
])
@pytest.mark.parametrize('args', [(), ('-u',)])
def test_password_of_the_db(code, args):
    err = stderr_of(code, *args)
    assert 'postgresql://someone:***@127.0.0.1:1/db' in err
    assert PASSWORD not in err


def test_dataflows_load_error():
    """dataflows puts the source that it failed to load in the message"""
    err = stderr_of('import dataflows as DF; DF.Flow(DF.load("env://DPP_DB_ENGINE", table="t", name="t")).process()')
    assert "Failed to load source 'postgresql://someone:***@" in err
    assert PASSWORD not in err


def test_address_that_is_not_in_the_environment():
    assert 'https://me:***@example.com/x' in stderr_of('raise ValueError("https://me:hunter2@example.com/x")')


def test_keys():
    err = stderr_of('import os; raise ValueError("key=" + os.environ["SOME_API_KEY"] + "&x=1")', SOME_API_KEY='abcd/1234+5')
    assert 'key=***&x=1' in err


def test_other_text_stays():
    text = 'שלום http://example.com:8080/a@b 12:30 someone@example.com INFO :a:b@c DEBUG=true'
    assert text in stderr_of('import sys; print(%r, file=sys.stderr)' % text, SOME_TOKEN='true', PYTHONIOENCODING='utf8')
